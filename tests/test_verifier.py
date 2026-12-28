"""Independent small fixtures for the verifier's record and evidence rules."""

from dataclasses import replace
from itertools import product
import json
import unittest

import pyarrow as pa

from aegis.demo import SCENARIOS, warehouse
from aegis.models import Evidence, FIELDS, TableHistory
from aegis.planner import verify
from aegis.reporting import Verdict


def frame(role, rows):
    return pa.Table.from_pylist([dict(zip(FIELDS[role], row)) for row in rows],
                               schema=pa.schema([(name, pa.int64()) for name in FIELDS[role]]))


def findings(evaluation, check_name):
    return {
        (item.code, item.table, item.invoice_id, item.line_number)
        for check in evaluation.checks if check.name == check_name
        for item in check.findings
    }


class RecordTests(unittest.TestCase):
    def setUp(self):
        self.expected = {
            "headers": frame("headers", [(11, 210), (22, 105)]),
            "lines": frame("lines", [(11, 1, 60), (11, 2, 140), (22, 1, 100)]),
            "tax": frame("tax", [(11, 10), (22, 5)]),
        }

    def run_case(self, changes=None, *, evidence=True, candidate=None):
        records = candidate if candidate is not None else self.expected | (changes or {})

        class Reader:
            def read(self, ref, history):
                return records[ref.table]

        inventory = {role: TableHistory(role, {1: index})
                     for index, role in enumerate(FIELDS, 1)}
        if evidence is True:
            evidence = Evidence("handwritten ledger", self.expected, complete=True)
        return verify("handwritten", Reader(), inventory, {1: evidence})

    def test_clean_and_shuffled_records(self):
        report = self.run_case({"lines": self.expected["lines"].take([2, 1, 0])})
        self.assertEqual(report.verdict, Verdict.VERIFIED)
        self.assertEqual(report.selected.version, 1)
        data = json.loads(report.to_json())
        self.assertEqual(data["release_status"], "HELD")
        self.assertIsNone(data["recovery_seconds"])
        self.assertIsNone(data["transaction_loss"])

    def test_duplicate_primary_and_composite_keys(self):
        report = self.run_case({
            "headers": frame("headers", [(11, 210), (11, 210), (22, 105)]),
            "lines": frame("lines", [(11, 1, 60), (11, 1, 140), (22, 1, 100)]),
            "tax": frame("tax", [(11, 10), (11, 10), (22, 5)]),
        })
        self.assertEqual(report.verdict, Verdict.INVALID)
        self.assertEqual(findings(report.candidates[0], "schema_values_and_keys"), {
            ("duplicate_key", "headers", 11, None),
            ("duplicate_key", "lines", 11, 1),
            ("duplicate_key", "tax", 11, None),
        })

    def test_missing_records_and_orphans(self):
        variants = [
            ("headers", [(11, 210)], {
                ("missing_header", "headers", 22, None), ("orphan_line", "lines", 22, 1),
                ("orphan_tax", "tax", 22, None),
            }, ("missing_invoice", "headers", 22, None)),
            ("lines", [(11, 1, 60), (11, 2, 140)], {
                ("missing_lines", "lines", 22, None),
            }, ("missing_expected_record", "lines", 22, 1)),
            ("tax", [(11, 10)], {
                ("missing_tax", "tax", 22, None),
            }, ("missing_expected_record", "tax", 22, None)),
        ]
        for role, rows, internal, comparison in variants:
            with self.subTest(role=role):
                report = self.run_case({role: frame(role, rows)})
                candidate = report.candidates[0]
                self.assertEqual(report.verdict, Verdict.INVALID)
                self.assertEqual(findings(candidate, "record_coverage"), internal)
                self.assertIn(comparison, findings(candidate, "reference_comparison"))

    def test_null_malformed_and_missing_fields(self):
        report = self.run_case({
            "headers": frame("headers", [(None, 210), (22, None)]),
            "lines": pa.table({"id": [11], "line": [1], "net": ["wrong"]}),
            "tax": pa.table({"id": [11]}),
        })
        self.assertEqual(report.verdict, Verdict.INVALID)
        self.assertEqual(findings(report.candidates[0], "schema_values_and_keys"), {
            ("null_value", "headers", None, None), ("null_value", "headers", 22, None),
            ("non_integer_field", "lines", None, None),
            ("invalid_integer_value", "lines", 11, 1),
            ("schema_fields_mismatch", "tax", None, None),
        })

    def test_internally_balanced_unexpected_invoice_and_line(self):
        report = self.run_case({
            "headers": frame("headers", [(11, 210), (22, 105), (33, 21)]),
            "lines": frame("lines", [(11, 1, 60), (11, 2, 140), (11, 3, 0),
                                     (22, 1, 100), (33, 1, 20)]),
            "tax": frame("tax", [(11, 10), (22, 5), (33, 1)]),
        })
        self.assertEqual(report.verdict, Verdict.INVALID)
        self.assertEqual(findings(report.candidates[0], "record_coverage"), set())
        self.assertEqual(findings(report.candidates[0], "reference_comparison"), {
            ("unexpected_invoice", "headers", 33, None), ("unexpected_record", "lines", 11, 3),
            ("unexpected_record", "lines", 33, 1), ("unexpected_record", "tax", 33, None),
        })

    def test_internally_balanced_monetary_swap(self):
        report = self.run_case({
            "headers": frame("headers", [(11, 105), (22, 210)]),
            "lines": frame("lines", [(11, 1, 60), (11, 2, 40), (22, 1, 200)]),
            "tax": frame("tax", [(11, 5), (22, 10)]),
        })
        self.assertEqual(report.verdict, Verdict.INVALID)
        self.assertIsNone(report.selected)
        candidate = report.candidates[0]
        self.assertEqual([check.status for check in candidate.checks
                          if check.name in {"invoice_totals", "synthetic_tax"}], ["PASS", "PASS"])
        self.assertEqual(findings(candidate, "reference_comparison"), {
            ("conflicting_amount", "headers", 11, None), ("conflicting_amount", "headers", 22, None),
            ("conflicting_amount", "lines", 11, 2), ("conflicting_amount", "lines", 22, 1),
            ("conflicting_amount", "tax", 11, None), ("conflicting_amount", "tax", 22, None),
        })

    def test_missing_partial_and_defective_evidence(self):
        cases = [
            (None, "MISSING"),
            (Evidence("ledger", self.expected), "PARTIAL"),
            (Evidence("ledger", {"headers": self.expected["headers"]}, complete=True), "PARTIAL"),
            (Evidence("ledger", self.expected | {"lines": frame("lines", [])}, complete=True),
             "INVALID"),
        ]
        for evidence, expected_status in cases:
            with self.subTest(status=expected_status):
                report = self.run_case(evidence=evidence)
                self.assertEqual(report.verdict, Verdict.UNVERIFIABLE)
                self.assertEqual(report.candidates[0].evidence, expected_status)
                self.assertIsNone(report.selected)

    def test_integer_arithmetic_beyond_sqlite_sum_range(self):
        maximum = 2**63 - 1
        report = self.run_case({
            "headers": frame("headers", [(11, 0)]),
            "lines": frame("lines", [(11, 1, maximum), (11, 2, maximum)]),
            "tax": frame("tax", [(11, 0)]),
        })
        candidate = report.candidates[0]
        self.assertEqual(report.verdict, Verdict.INVALID)
        self.assertEqual(findings(candidate, "invoice_totals"), {("incorrect_gross", "headers", 11, None)})
        self.assertEqual(findings(candidate, "synthetic_tax"), {("incorrect_synthetic_tax", "tax", 11, None)})


class IcebergVerifierTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.demo = cls.enterClassContext(warehouse(cache_size=21))

    def verify(self, name, histories=None, evidence=None, **options):
        return verify(name, self.demo.reader, histories or self.demo.available(SCENARIOS[name]),
                      self.demo.evidence if evidence is None else evidence, **options)

    def test_all_216_original_combinations(self):
        mixed_failures = approvals = 0
        for versions in product(range(1, 7), repeat=3):
            with self.subTest(versions=versions):
                histories = self.demo.available(tuple(range(1, v + 1) for v in versions))
                report = self.verify("exhaustive", histories)
                self.assertEqual(report.verdict, Verdict.VERIFIED)
                self.assertEqual(report.selected.version, min(versions))
                approvals += 1
                for role, ref in report.selected.snapshots.items():
                    self.assertEqual(ref.snapshot_id, histories[role].complete[min(versions)])
                if report.observed:
                    invoice_ids = {
                        item.invoice_id for check in report.observed.checks
                        if check.name in {"invoice_totals", "synthetic_tax"}
                        for item in check.findings
                    }
                    self.assertTrue(invoice_ids)
                    self.assertEqual(report.observed.verdict, Verdict.INVALID)
                    mixed_failures += 1
                    if versions == (6, 5, 6):
                        self.assertEqual(len(invoice_ids), 999)
        self.assertEqual((approvals, mixed_failures), (216, 210))

    def test_corrupted_batch_falls_back_to_v6(self):
        report = self.verify("corrupted")
        self.assertEqual(report.selected.version, 6)
        rejected = report.candidates[0]
        self.assertEqual(rejected.version, 7)
        self.assertEqual(rejected.verdict, Verdict.INVALID)
        self.assertEqual({i[2] for i in findings(rejected, "reference_comparison")}, {1, 2})
        self.assertEqual([check.status for check in rejected.checks
                          if check.name in {"invoice_totals", "synthetic_tax"}], ["PASS", "PASS"])

    def test_gap_and_no_common_version(self):
        report = self.verify("history-gaps")
        self.assertEqual(report.selected.version, 2)
        self.assertEqual([item.version for item in report.candidates], [6, 5, 4, 3, 2])
        self.assertIn(("version_unavailable", "lines", None, None),
                      findings(report.candidates[0], "inventory"))
        empty = self.verify("disjoint", self.demo.available(((1,), (2,), (3,))))
        self.assertEqual(empty.verdict, Verdict.UNVERIFIABLE)
        self.assertIsNone(empty.selected)

    def test_missing_evidence_and_candidate_limit(self):
        refused = self.verify("missing-evidence", evidence={})
        self.assertEqual(refused.verdict, Verdict.UNVERIFIABLE)
        self.assertEqual(len(refused.candidates), 7)
        limited = self.verify("corrupted", max_candidates=1)
        self.assertEqual(limited.verdict, Verdict.SEARCH_INCOMPLETE)
        self.assertIsNone(limited.selected)
        self.assertEqual(limited.candidates[0].version, 7)
        self.assertIn("V6", limited.search_note)

    def test_snapshot_identity_failures(self):
        history = self.demo.histories["headers"]
        cases = [
            (0, "invalid_snapshot_id"),
            (None, "invalid_snapshot_id"),
            (2**63 - 1, "snapshot_not_found"),
            (self.demo.histories["lines"].complete[6], "snapshot_not_found"),
            (history.complete[5], "snapshot_version_mismatch"),
            (min(history.intermediate), "intermediate_snapshot"),
        ]
        for snapshot_id, code in cases:
            with self.subTest(code=code):
                histories = self.demo.available(((6,),) * 3)
                histories["headers"] = replace(history, complete={6: snapshot_id})
                report = self.verify("wrong-snapshot", histories)
                self.assertEqual(report.verdict, Verdict.UNVERIFIABLE)
                self.assertIsNone(report.selected)
                self.assertEqual(findings(report.candidates[0], "snapshot_reads"),
                                 {(code, "headers", None, None)})

    def test_snapshot_data_io_failure_allows_audited_fallback(self):
        with warehouse() as demo:
            histories = demo.available(((5, 6),) * 3)
            header = histories["headers"].ref(6)
            table = demo.reader.catalog.load_table(header.table)
            (task,) = table.scan(snapshot_id=header.snapshot_id).plan_files()
            # This warehouse belongs only to this test.
            table.io.delete(task.file.file_path)
            report = verify("unreadable-snapshot", demo.reader, histories, demo.evidence)
        self.assertEqual(report.selected.version, 5)
        self.assertEqual(findings(report.candidates[0], "snapshot_reads"),
                         {("snapshot_unreadable", "headers", None, None)})

    def test_report_has_exact_physical_ids_and_intermediate_inventory(self):
        report = self.verify("clean")
        data = json.loads(report.to_json())
        for role in FIELDS:
            sid = self.demo.histories[role].complete[6]
            self.assertEqual(data["selected"]["snapshots"][role]["snapshot_id"], str(sid))
            self.assertEqual(len(data["inventory"][role]["intermediate_snapshot_ids"]), 6)
            self.assertEqual(len(data["inventory"][role]["complete"]), 6)
