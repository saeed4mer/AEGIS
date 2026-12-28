"""Deterministic safety checks and assertions over a fresh real M5 integration run."""

from pathlib import Path
from subprocess import TimeoutExpired
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import patch
from uuid import UUID
import json
import os

import pyarrow as pa

from aegis.m2.store import EvidenceStore, Identity
from aegis.lakehouse_schema import HISTORY_SCHEMAS
from aegis.recovery import assess, object_key, record_fingerprint, schema_fields
from aegis.reporting import Evaluation, Verdict
from lab.m5_demo import supervise_assessment
from lab.m5_faults import RecoveryRun, transform
from lab.m4b_stream import read, save


IDENTITY = Identity(str(UUID(int=1)), str(UUID(int=2)))
RUN_ID = str(UUID(int=3))
INTEGRATION_ROOT = os.environ.get("AEGIS_M5_INTEGRATION_ROOT")


class RecoverySafetyTests(TestCase):
    def test_warehouse_path_guard(self):
        root = "s3://aegis-recovery/namespace/table"
        self.assertEqual(object_key(root + "/data/rows.parquet", root),
                         "aegis-recovery/namespace/table/data/rows.parquet")
        for uri in ("s3://aegis-history/namespace/table/data/primary.parquet", "file:///D:/AEGIS/primary",
                    root + "-other/data/rows.parquet", root + "/../primary.parquet",
                    root + "/%2e%2e/primary.parquet", root + "/data/rows.parquet?endpoint=primary",
                    root + "/data/rows.parquet#primary", root + "/data//rows.parquet"):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                object_key(uri, root)

    def test_record_fingerprint_is_order_independent_and_preserves_duplicates(self):
        original = pa.table({"seq": [1, 2], "invoice_id": [20, 30]})
        reversed_rows = original.take(pa.array([1, 0]))
        repeated_row = original.take(pa.array([0, 1, 0]))
        self.assertEqual(record_fingerprint(original), record_fingerprint(reversed_rows))
        self.assertNotEqual(record_fingerprint(original), record_fingerprint(repeated_row))

    def test_snapshot_schema_round_trips_through_the_json_inventory(self):
        for schema in HISTORY_SCHEMAS.values():
            fields = schema_fields(schema)
            self.assertEqual(fields, json.loads(json.dumps(fields)))
            self.assertNotIn("schema-id", fields)

    def test_wrong_invoice_fixture_preserves_business_arithmetic(self):
        records = {
            "headers": pa.table({"invoice_id": [202, 303], "gross_fils": [210, 420]}),
            "lines": pa.table({"invoice_id": [202, 202, 303, 303], "net_fils": [60, 140, 200, 200]}),
            "tax": pa.table({"invoice_id": [202, 303], "tax_fils": [10, 20]}),
        }
        altered = {role: transform("wrong-invoices", role, rows)[0].to_pylist() for role, rows in records.items()}
        self.assertEqual({row["invoice_id"]: row["gross_fils"] for row in altered["headers"]}, {202: 420, 303: 210})
        for row in altered["headers"]:
            invoice = row["invoice_id"]
            tax = sum(t["tax_fils"] for t in altered["tax"] if t["invoice_id"] == invoice)
            net = sum(line["net_fils"] for line in altered["lines"] if line["invoice_id"] == invoice)
            self.assertEqual((row["gross_fils"], net), (net + tax, 20 * tax))

    def test_fault_controller_rejects_non_lab_paths_and_mismatched_authority(self):
        with self.assertRaises(ValueError):
            RecoveryRun("runs/m4-staged-final", RUN_ID, create=True)
        with self.assertRaises(ValueError):
            RecoveryRun("outside/m5-test", RUN_ID, create=True)
        with self.assertRaises(ValueError):
            RecoveryRun("runs/m5-test", "no-run-id", create=True)
        scope = RecoveryRun.__new__(RecoveryRun)
        scope.token = UUID(RUN_ID).hex
        scope.root = Path.cwd() / "runs" / "m5-scope-test"
        scope.warehouse = f"s3://aegis-m5-{scope.token}"
        with self.assertRaises(ValueError):
            scope.evidence_fault("missing-evidence", ["../input.json"])
        with self.assertRaises(ValueError):
            scope.evidence_fault("clean", ["input.json"])
        with self.assertRaises(ValueError):
            scope.delete_recovery_object(None, "missing-object", {"namespace": "invoice_history", "through": 4},
                                         "s3://aegis-history/primary.parquet")

    def test_search_budget_and_primary_isolation_never_approve(self):
        attempted = []

        def evaluate(candidate):
            cut = candidate["through"]
            attempted.append(cut)
            return Evaluation(cut, {}, Verdict.INVALID if cut == 4 else Verdict.VERIFIED, "AVAILABLE", []), None

        candidates = [{"through": cut} for cut in (2, 4)]
        with TemporaryDirectory() as temporary:
            store = EvidenceStore(temporary, IDENTITY)
            stopped = assess(RUN_ID, "interrupted", candidates, evaluate, store, {}, None, {"passed": True},
                             max_candidates=1)
            self.assertEqual(attempted, [4])
            self.assertEqual(stopped["verdict"], "SEARCH_INCOMPLETE")
            self.assertIsNone(stopped["selected"])
            self.assertIsNone(stopped["transaction_loss"])
            self.assertEqual(stopped["unknown_recovery_tail"], {"after": 0})
            blocked = assess(RUN_ID, "clean", candidates, evaluate, store, {}, 4, {"passed": False})
            self.assertEqual(attempted, [4])
            self.assertEqual(blocked["verdict"], "SEARCH_INCOMPLETE")
            self.assertEqual(blocked["release_status"], "HELD")

    def test_report_is_deterministic_except_observed_timing(self):
        def evaluate(candidate):
            cut = candidate["through"]
            verdict = Verdict.INVALID if cut == 4 else Verdict.VERIFIED
            return Evaluation(cut, {}, verdict, "AVAILABLE", []), {}

        with TemporaryDirectory() as temporary:
            store = EvidenceStore(temporary, IDENTITY)
            original = [{"through": n} for n in (2, 4)]
            results = [assess(RUN_ID, "partial", candidates, evaluate, store, {}, 4, {"passed": True})
                       for candidates in (original, list(reversed(original)))]
            for result in results:
                result.pop("verification_seconds")
                result.pop("recovery_seconds")
            self.assertEqual(*results)
            self.assertEqual(results[0]["selected_cut"], 2)
            self.assertEqual(results[0]["repair_advice"]["committed_range_outside_selected_prefix"],
                             {"first": 3, "last": 4})

    def test_timed_out_verifier_still_publishes_a_held_incomplete_report(self):
        with TemporaryDirectory() as temporary:
            scope = RecoveryRun.__new__(RecoveryRun)
            scope.root = Path(temporary).resolve()
            scope.run_id = RUN_ID
            bundle = scope.bundle("clean")
            bundle.mkdir(parents=True)
            save(bundle / "input.json", {"source_run": {"source_id": IDENTITY.source_id, "run_id": IDENTITY.run_id},
                                         "source_head": 4, "candidates": [{"through": 4}]})
            save(scope.child("outage.json"), {"timing": {}})
            with patch("lab.m5_demo.run", side_effect=TimeoutExpired("assess", 120)):
                self.assertEqual(supervise_assessment(scope, "clean"), 3)
            report = read(bundle / "assessment.json")
            self.assertEqual((report["verdict"], report["release_status"], report["selected_cut"]),
                             ("SEARCH_INCOMPLETE", "HELD", None))
            self.assertIn("120 seconds", report["search_note"])


@skipUnless(INTEGRATION_ROOT, "Set AEGIS_M5_INTEGRATION_ROOT to a completed all-scenario native drill")
class NativeRecoveryTests(TestCase):
    def setUp(self):
        self.root = Path(INTEGRATION_ROOT)

    def report(self, scenario):
        return read(self.root / "bundles" / scenario / "assessment.json")

    def test_expected_verdicts_no_unsafe_approval(self):
        expectations = {
            "clean": ("VERIFIED", 4, "VERIFIED", None),
            "partial": ("VERIFIED", 2, "INVALID", "missing_history_row"),
            "missing-revision": ("VERIFIED", 2, "INVALID", "missing_history_row"),
            "duplicate": ("VERIFIED", 2, "INVALID", "duplicate_physical_row"),
            "conflicting-row": ("VERIFIED", 2, "INVALID", "history_amount_mismatch"),
            "wrong-invoices": ("VERIFIED", 2, "INVALID", "history_identity_mismatch"),
            "missing-evidence": ("UNVERIFIABLE", None, "UNVERIFIABLE", "history_evidence_unavailable"),
            "damaged-evidence": ("UNVERIFIABLE", None, "UNVERIFIABLE", "history_evidence_unavailable"),
            "missing-object": ("VERIFIED", 2, "UNVERIFIABLE", "restored_snapshot_unverifiable"),
            "writer-conflict": ("VERIFIED", 2, "INVALID", "unresolved_conflict"),
            "upstream-conflict": ("UNVERIFIABLE", None, "UNVERIFIABLE", "unresolved_conflict_uncertain_scope"),
            "interrupted": ("SEARCH_INCOMPLETE", None, "INVALID", "missing_history_row"),
            "reference-leak": ("VERIFIED", 2, "UNVERIFIABLE", "restored_snapshot_unverifiable"),
        }
        for scenario, (verdict, cut, newest, reason) in expectations.items():
            with self.subTest(scenario=scenario):
                value = self.report(scenario)
                self.assertEqual((value["verdict"], value["selected_cut"], value["release_status"]),
                                 (verdict, cut, "HELD"))
                self.assertEqual(value["candidates"][0]["version"], 4)
                self.assertEqual(value["candidates"][0]["verdict"], newest)
                if reason:
                    self.assertIn(reason, {item["code"] for check in value["candidates"][0]["checks"]
                                           for item in check["findings"]})
                self.assertFalse(value["repair_advice"]["transaction_replay_executed"])
        self.assertEqual(len(self.report("interrupted")["candidates"]), 1)
        self.assertEqual([candidate["version"] for candidate in self.report("missing-evidence")["candidates"]], [4, 2])

    def test_primary_ports_and_files_are_inaccessible_from_recovery(self):
        value = self.report("clean")
        outage = value["primary_outage"]
        self.assertTrue(outage["passed"])
        self.assertTrue(outage["primary_postgres_stopped"])
        self.assertFalse(outage["still_running_flink_pids"])
        self.assertFalse(outage["primary_object_readable_using_recovery"])
        self.assertEqual(outage["primary_seaweedfs_shutdown"]["exit_code"], 0)
        self.assertEqual(read(self.root / "observed.json")["recovery_seaweedfs_shutdown"]["exit_code"], 0)
        self.assertNotEqual(outage["primary_storage"], outage["recovery_storage"])
        self.assertNotEqual(outage["primary_s3"], outage["recovery_object_endpoint"])
        self.assertTrue(all(p["connection_refused"] for p in outage["primary_service_probes"].values()))
        for candidate in value["inventory"]["available_candidates"]:
            for role, mapping in candidate["tables"].items():
                origin = mapping["origin"]["pin"]
                restored = mapping["restore"]
                self.assertNotEqual(origin["table_uuid"], restored["table_uuid"])
                self.assertNotEqual(origin["snapshot_id"], restored["snapshot_id"])
                self.assertEqual(origin["summary"]["engine-name"], "flink")
                self.assertEqual(origin["summary"]["aegis.writer.group"], value["independent_evidence"]["input_fences"][
                    "baseline"]["topic"].removesuffix(".baseline") + ".history")
                self.assertTrue(mapping["matches_origin_records"])
                self.assertGreaterEqual(len(mapping["files"]), 4)
                self.assertTrue(all(uri.startswith(outage["recovery_warehouse"] + "/") for uri in mapping["files"]))
        leak = self.report("reference-leak")
        errors = [item["details"]["error"] for check in leak["candidates"][0]["checks"] for item in check["findings"]]
        self.assertTrue(any("outside recovery location" in error and "s3://aegis-history" in error for error in errors))

    def test_advice_and_conclusive_evidence_gaps(self):
        partial = self.report("partial")
        self.assertEqual(partial["independent_evidence"]["validated_through"], 4)
        self.assertEqual(partial["repair_advice"]["committed_range_outside_selected_prefix"], {"first": 3, "last": 4})
        self.assertTrue(partial["repair_advice"]["usable_audit_and_kafka_inputs_through_source_head"])
        self.assertEqual({seq for item in partial["known_missing_committed_transactions"]
                          for seq in item["sequences"]}, {3, 4})
        damaged = self.report("damaged-evidence")
        self.assertIsNone(damaged["independent_evidence"]["validated_through"])
        self.assertIn("checksum mismatch", damaged["independent_evidence"]["validation_error"])
        self.assertFalse(damaged["repair_advice"]["usable_audit_and_kafka_inputs_through_source_head"])
