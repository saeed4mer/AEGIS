"""Deterministic refusal cases and native Iceberg replay and publication checks."""

from collections import Counter
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import os
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from uuid import UUID, uuid4

import pyarrow as pa

from aegis.history import TABLES
from aegis.m2.store import EvidenceStore, Identity, SOURCE_KIND, data_name, json_bytes, manifest_name, row_counts
from aegis.recovery import digest
from aegis.replay_ledger import open_ledger
from aegis.replay_plan import build_plan, retained_revisions
from lab.m4b_stream import read
from lab.m5_faults import RecoveryRun
from lab.m6_recovery import Run, interrupt_at


IDENTITY = Identity(str(UUID(int=1)), str(UUID(int=2)))
STAMP = "2026-01-01T00:00:00Z"
SOURCE = {"source_id": IDENTITY.source_id, "run_id": IDENTITY.run_id}
M5 = os.environ.get("AEGIS_M5_INTEGRATION_ROOT")
REDRIVE = os.environ.get("AEGIS_M6_REDRIVE_ROOT")


class PlanTests(TestCase):
    def setUp(self):
        temporary = self.enterContext(TemporaryDirectory())
        self.store = EvidenceStore(temporary, IDENTITY)
        evidence = [{"seq": seq, "request_id": str(UUID(int=seq + 20)), "revision_id": str(UUID(int=seq + 10)),
                     "invoice_id": 12, "gross": 21 * seq, "line_nets": [20 * seq], "tax": seq,
                     "recorded_at": STAMP, "schema_version": 1} for seq in range(1, 4)]
        payload = b"".join(map(json_bytes, evidence))
        checksum = sha256(payload).hexdigest()
        name = data_name(1, 3, checksum)
        (self.store.root / name).write_bytes(payload)
        (self.store.root / manifest_name(1, 3)).write_bytes(json_bytes({"schema_version": 1, "identity": SOURCE,
            "source_kind": SOURCE_KIND, "first_seq": 1, "last_seq": 3, "exported_at": STAMP,
            "row_counts": row_counts(evidence), "file": name, "sha256": checksum}))
        self.source = {"source_run": SOURCE, "source_head": 3, "source_head_basis": "test fixture",
                       "recovery_run_id": str(UUID(int=4))}
        self.assessment = {"verdict": "VERIFIED", "selected_cut": 1, "source_run": SOURCE,
                           "recovery_run_id": self.source["recovery_run_id"], "selected": {"version": 1}}
        self.start = {"through": 1, "tables": {role: {"restore": {"table": name}, "restore_schema": {}}
                                                for role, name in TABLES.items()}}
        windows = {channel: {"topic": f"test.{channel}", "partition": 0, "start": 0, "end": 0, "records": []}
                   for channel in ("baseline", "revisions", "dlq", "quarantine")}
        windows["baseline"]["checkpoint_offset"] = 0
        for row in evidence:
            seq = row["seq"]
            body = {key: row[key] for key in ("seq", "revision_id", "invoice_id", "gross", "line_nets", "tax")}
            body.update(**SOURCE, id=f"{IDENTITY.source_id}/{IDENTITY.run_id}/{seq}", channel="revisions",
                        currency="AED", occurred_at=STAMP, xid=seq, begin_lsn=seq * 10, commit_lsn=seq * 10 + 5,
                        event_count=3)
            windows["revisions"]["records"].append({"offset": seq - 1, "key": body["id"], "body": body})
        windows["revisions"].update(end=3, checkpoint_offset=3)
        self.capture = {"schema_version": 1, **SOURCE, "topic_prefix": "test", "group": "test.history",
                        "baseline_cut": 0, "baseline_end": 0, "input_through": 3, "input_closed": True,
                        "channels": windows}

    def plan(self):
        return build_plan(source=self.source, assessment=self.assessment, starting=self.start, capture=self.capture,
                          store=self.store, evidence_refs=[], destination={"warehouse": "s3://test"}, scenario="partial")

    def append(self, channel, key, body):
        window = self.capture["channels"][channel]
        window["records"].append({"offset": window["end"], "key": key, "body": body})
        window["end"] += 1
        if "checkpoint_offset" in window:
            window["checkpoint_offset"] += 1

    def test_exact_plan_and_duplicate_redelivery(self):
        entry = self.capture["channels"]["revisions"]["records"][1]
        self.append("revisions", entry["key"], entry["body"])
        plan = self.plan()
        self.assertEqual(plan, self.plan())
        self.assertEqual(plan["status"], "EXECUTABLE")
        self.assertEqual(plan["replay_interval"], {"first": 2, "last": 3})
        self.assertEqual([item["seq"] for item in plan["transactions"]], [2, 3])
        self.assertEqual(plan["transactions"][0]["offsets"], [1, 3])
        self.assertEqual(plan["sha256"], digest({key: value for key, value in plan.items() if key != "sha256"}))

    def test_unknown_head_has_no_executable_interval(self):
        self.source["source_head"] = None
        plan = self.plan()
        self.assertEqual(plan["status"], "REFUSED")
        self.assertIsNone(plan["replay_interval"])
        self.assertFalse(plan["transactions"])

    def test_missing_input_is_never_filled_from_available_audit(self):
        window = self.capture["channels"]["revisions"]
        window["records"].pop()
        window.update(end=2, checkpoint_offset=2)
        plan = self.plan()
        self.assertEqual(plan["status"], "REFUSED")
        self.assertEqual(plan["independent_evidence"]["validated_through"], 3)
        self.assertFalse(plan["transactions"])

    def test_conflicting_payload_and_unresolved_dead_letters_refuse(self):
        entry = deepcopy(self.capture["channels"]["revisions"]["records"][1])
        entry["body"].update(gross=63, tax=3, line_nets=[60])
        self.append("revisions", entry["key"], entry["body"])
        self.append("dlq", "ambiguous", {"id": "ambiguous", "reason": "incomplete", "channel": "dlq"})
        plan = self.plan()
        self.assertEqual(plan["status"], "REFUSED")
        self.assertIn("conflicting_duplicate:2", str(plan["refusal_reasons"]))
        self.assertEqual(plan["outstanding_conflicts"][0]["code"], "unresolved_conflict_uncertain_scope")

    def test_out_of_order_capture_and_unsupported_payload_refuse(self):
        items = self.capture["channels"]["revisions"]["records"]
        items[1]["body"], items[2]["body"] = items[2]["body"], items[1]["body"]
        for item in items:
            item["key"] = item["body"]["id"]
        with self.assertRaisesRegex(ValueError, "out of source order"):
            retained_revisions(self.capture, IDENTITY, 3)
        self.assertEqual(self.plan()["status"], "REFUSED")
        items[0]["body"]["new_field"] = True
        self.assertIn("Unsupported live revision", str(self.plan()["refusal_reasons"]))

    def test_wrong_source_and_run_are_rejected(self):
        for key in SOURCE:
            with self.subTest(key=key):
                self.assessment["source_run"] = {**SOURCE, key: str(UUID(int=78))}
                with self.assertRaisesRegex(ValueError, "starting assessment"):
                    self.plan()


class LedgerTests(TestCase):
    def test_uncertain_attempt_survives_reopen_and_records_retry(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        path = root / "ledger.sqlite"
        with open_ledger(path) as ledger:
            first = ledger.begin("plan")
        with open_ledger(path) as ledger:
            second = ledger.begin("plan")
            ledger.finish(second, "VERIFIED")
            self.assertEqual(ledger.db.execute("SELECT id, status, retry_of FROM attempts ORDER BY rowid").fetchall(),
                             [(first, "UNCERTAIN", None), (second, "VERIFIED", first)])

    def test_pointer_is_one_transaction_and_readers_see_complete_manifests(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        path = root / "ledger.sqlite"
        with open_ledger(path) as writer, open_ledger(path) as reader:
            old = {"tables": {role: "old" for role in TABLES}}
            writer.activate({**old, "manifest_id": digest(old)}, "operator", "approve")
            new = {"tables": {role: "new" for role in TABLES}}
            # The trace observes a second connection at the final publication statement before commit.
            observations = []
            writer.db.set_trace_callback(lambda sql: observations.append(reader.active()["manifest"]["tables"])
                                         if sql == "COMMIT" else None)
            writer.activate({**new, "manifest_id": digest(new)}, "operator", "approve")
            self.assertEqual(observations, [old["tables"]])
            self.assertEqual(reader.active()["manifest"]["tables"], new["tables"])


@skipUnless(M5, "Set AEGIS_M5_INTEGRATION_ROOT to a completed all-scenario native drill")
class NativeReplayTests(TestCase):
    def test_native_replay_interruption_verification_and_rollback(self):
        source_path = Path(M5)
        scope = RecoveryRun(source_path, read(source_path / "recovery-run.json")["recovery_run_id"])
        run = Run(scope, scope.root.parent / f"m6-test-{uuid4().hex[:12]}")
        assessment_path = scope.bundle("partial") / "assessment.json"
        assessment_bytes = assessment_path.read_bytes()
        with run.session() as operation:
            plan, anchor, *_ = operation.plan("partial")
            self.assertEqual((plan["starting_cut"], plan["target_cut"]), (2, 4))
            self.assertIsNone(operation.ledger.active())
            self.assertFalse(run.warehouse_path.exists())
            conflicting, *_ = operation.plan("writer-conflict")
            self.assertEqual(conflicting["status"], "REFUSED")
            with self.assertRaisesRegex(ValueError, "no unique verified starting cut"):
                operation.plan("upstream-conflict")
            path = run.child(f"plan-{plan['plan_id']}.json")
            for key in ("starting_snapshots", "source_run"):
                changed = deepcopy(plan)
                if key == "starting_snapshots":
                    changed[key]["headers"]["snapshot_id"] = "7"
                else:
                    changed[key]["run_id"] = str(uuid4())
                path.write_bytes(json_bytes(changed))
                with self.assertRaisesRegex(ValueError, "stale, modified"):
                    operation.load(plan["plan_id"])
            path.write_bytes(json_bytes(plan))
            starting = operation.record(plan, "starting", anchor)
        with run.session(writer=True) as operation:
            old = operation.approve(starting["report_id"], "native test")
            loaded = operation.load(plan["plan_id"])
            incomplete = operation.execute(loaded, after_commit=interrupt_at(3))
            self.assertEqual(incomplete["verdict"], "UNVERIFIABLE")
            self.assertIn("headers committed", incomplete["execution_error"])
            with self.assertRaisesRegex(ValueError, "unverified"):
                operation.approve(incomplete["report_id"], "native test")
            self.assertEqual(operation.ledger.active()["manifest"], old)
            persisted = operation.ledger.db.execute("SELECT role, status FROM observations WHERE attempt = ? AND seq = 3",
                                                    (incomplete["attempt"],)).fetchall()
            self.assertEqual(persisted, [("headers", "WRITE_INTENT")])
            _, _, rows, schemas, store, capture = loaded
            replay = operation.writer(plan, rows, schemas, store, capture)
            _, physical = replay.preflight()
            self.assertEqual({role: list(writes) for role, writes in physical.items()},
                             {"headers": [2, 3], "lines": [2], "tax": [2]})
        with run.session(writer=True) as operation:
            loaded = operation.load(plan["plan_id"])
            repaired = operation.execute(loaded)
            again = operation.execute(loaded)
            self.assertEqual(repaired["verdict"], "VERIFIED")
            self.assertEqual(again["verdict"], "VERIFIED")
            self.assertEqual((repaired["table_commits"], repaired["reconciled_table_writes"]), (5, 4))
            self.assertEqual((again["table_commits"], again["reconciled_table_writes"]), (0, 9))
            for key in ("logical_history", "latest_invoice_projection", "pins"):
                self.assertEqual(repaired[key], again[key])
            self.assertEqual(again["logical_history"]["invoice_revision_counts"], {"101": 1, "202": 2, "303": 1})
            self.assertEqual({role: item["rows"] for role, item in again["logical_history"]["records"].items()},
                             {"headers": 4, "lines": 9, "tax": 4})
            expected = loaded[4].expected(4)
            self.assertEqual(again["latest_invoice_projection"],
                             {role: frame.to_pylist() for role, frame in expected.records.items()})
            self.assertEqual(again["assessment"]["evidence"]["status"], "COMPARED")
            self.assertTrue(all(check["status"] == "PASS" for check in again["assessment"]["checks"]))
            statuses = operation.ledger.db.execute("SELECT status FROM observations WHERE attempt = ? AND seq = 3",
                                                   (repaired["attempt"],)).fetchall()
            self.assertEqual(Counter(status for status, in statuses),
                             {"RECONCILED": 1, "WRITE_INTENT": 2, "COMMITTED": 2, "UNIT_COMPLETE": 1})
            with self.assertRaisesRegex(ValueError, "stale"):
                operation.approve(repaired["report_id"], "native test")
            with self.assertRaisesRegex(ValueError, "operator"):
                operation.approve(again["report_id"], "")
            self.assertEqual(operation.ledger.active()["manifest"], old)
            published = operation.approve(again["report_id"], "native test")
            self.assertEqual(operation.ledger.active()["manifest"], published)
            self.assertEqual(set(published["tables"]), set(TABLES))
            self.assertEqual(operation.read_active()["latest_invoice_projection"], again["latest_invoice_projection"])
            self.assertEqual(operation.rollback("native test"), old)
            self.assertEqual(operation.ledger.active()["manifest"], old)

            _, _, rows, schemas, store, capture = loaded
            replay = operation.writer(plan, rows, schemas, store, capture)
            headers = replay.table("headers")
            row = headers.scan().to_arrow().slice(0, 1)
            altered = row.set_column(row.schema.get_field_index("gross_fils"), row.schema.field("gross_fils"),
                                     pa.array([row["gross_fils"][0].as_py() + 1], type=pa.int64()))
            headers.append(altered)
            refused = operation.execute(loaded)
            self.assertEqual(refused["verdict"], "UNVERIFIABLE")
            with self.assertRaisesRegex(ValueError, "stale|unverified"):
                operation.approve(again["report_id"], "native test")
            self.assertEqual(operation.ledger.active()["manifest"], old)
            self.assertEqual(operation.load(plan["plan_id"])[1]["pins"], starting["pins"])
        self.assertEqual(assessment_path.read_bytes(), assessment_bytes)


@skipUnless(REDRIVE, "Set AEGIS_M6_REDRIVE_ROOT to the native Flink redrive artifact directory")
class NativeRedriveTests(TestCase):
    def test_exact_expiration_resolution_and_conflict_quarantine(self):
        root = Path(REDRIVE)
        result, quarantine, closure, input_fault = (read(root / name) for name in
            ("redrive-report.json", "quarantine.json", "resolution.json", "fault-input.json"))
        self.assertEqual(result["resolution"], closure["resolution"])
        self.assertEqual(result["resolution"]["status"], "RESOLVED")
        source = quarantine["dead_letters"]
        self.assertEqual(source[0]["body"]["reason"], "incomplete")
        self.assertEqual(digest(source[0]), result["resolution"]["dlq_sha256"])
        self.assertEqual(digest(input_fault["withheld"]), result["resolution"]["missing_event_sha256"])
        self.assertEqual(result["logical_revision_count_after_redelivery_and_conflict"], 1)
        self.assertEqual(result["negative_probe"][0]["body"]["reason"], "late_or_reused_xid")
        self.assertEqual((result["unrepaired_verdict"], result["post_conflict_verdict"]), ("HELD", "HELD"))
        self.assertTrue(result["original_dead_letter_unchanged"])
        self.assertTrue(result["original_rejected_input_unchanged"])
        self.assertTrue(result["resolution"]["audit_prefix_sha256"])
