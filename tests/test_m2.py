"""Real PostgreSQL, durable evidence, and offline Iceberg integration tests."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

import psycopg2

from aegis.m2 import exporter
from aegis.m2.recovery import verify_recovery
from aegis.m2.source import write_invoice
from aegis.m2.store import EvidenceError, EvidenceStore, Identity, json_bytes, manifest_name
from lab.aegis_postgres import LocalPostgres
from lab.m2_demo import run_cases, save_candidates


PORTABLE_BIN = Path(".venv/pg-tools/pgsql/bin")


def postgres_bin():
    configured = os.environ.get("AEGIS_PG_BIN")
    if configured:
        return Path(configured).resolve(strict=True)
    if PORTABLE_BIN.is_dir():
        return PORTABLE_BIN.resolve()
    pg_ctl = shutil.which("pg_ctl")
    if pg_ctl:
        return Path(pg_ctl).parent
    raise RuntimeError("Set AEGIS_PG_BIN to PostgreSQL's bin directory. See docs/M2_ARCHITECTURE.md.")


class PostgresEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        work = TemporaryDirectory(prefix="aegis-pg-tests-")
        cls.addClassCleanup(work.cleanup)
        cls.root = Path(work.name)
        cls.lab = LocalPostgres(postgres_bin(), cls.root / "primary")
        cls.lab.initialize()
        cls.addClassCleanup(cls.lab.stop)
        cls.source = cls.lab.source()

    def setUp(self):
        self.identity = self.source.create_run(uuid4())
        self.run_id = self.identity.run_id
        self.store = EvidenceStore(self.root / self.run_id, self.identity)

    def invoice(self, request=1, *, invoice=17, gross=210, lines=(60, 140), tax=10):
        return self.run_id, UUID(int=request), UUID(int=100 + request), invoice, gross, lines, tax

    def history(self):
        self.source.write(*self.invoice())
        self.source.write(*self.invoice(2, invoice=22, gross=420, lines=(190, 210), tax=20))
        self.source.write(*self.invoice(3, gross=315, lines=(300,), tax=15))

    def test_atomic_visibility_and_restricted_roles(self):
        with closing(self.source.connect("writer")) as connection, connection.cursor() as cursor:
            self.assertEqual(write_invoice(cursor, *self.invoice()), (1, True))
            self.assertEqual(self.source.read_outbox(self.identity), (0, []))
            self.assertEqual(self.source.read_business(self.identity, 0), {"headers": [], "lines": [], "tax": []})
            connection.commit()
        self.assertEqual(self.source.read_business(self.identity, 1), {
            "headers": [{"id": 17, "gross": 210}],
            "lines": [{"id": 17, "line": 1, "net": 60}, {"id": 17, "line": 2, "net": 140}],
            "tax": [{"id": 17, "tax": 10}],
        })
        head, records = self.source.read_outbox(self.identity)
        self.assertEqual(head, 1)
        self.assertEqual(len(records), 1)
        row = records[0]
        self.assertEqual((row["seq"], row["invoice_id"], row["gross"], row["line_nets"], row["tax"]),
                         (1, 17, 210, [60, 140], 10))
        for role, query in (
            ("reader", "SELECT seq FROM audit.outbox"),
            ("auditor", "SELECT gross FROM business.invoice_header"),
            ("auditor", "DELETE FROM audit.outbox"),
            ("writer", "DELETE FROM business.invoice_header"),
        ):
            with self.subTest(role=role, query=query), closing(self.source.connect(role)) as connection:
                with connection.cursor() as cursor, self.assertRaises(psycopg2.errors.InsufficientPrivilege):
                    cursor.execute(query)

    def test_rollback_after_staged_writes_and_continuous_sequence(self):
        self.assertEqual(self.source.write(*self.invoice()), (1, True))
        with closing(self.source.connect("writer")) as connection, connection.cursor() as cursor:
            self.assertEqual(write_invoice(cursor, *self.invoice(2, invoice=23)), (2, True))
            connection.rollback()
        with self.assertRaises(psycopg2.errors.NotNullViolation):
            self.source.write(*self.invoice(3, invoice=24, lines=(60, None)))
        with self.assertRaises(psycopg2.errors.CheckViolation):
            self.source.write(*self.invoice(4, invoice=25, tax=11))
        with closing(self.source.connect("admin")) as connection, connection.cursor() as cursor:
            for table, expected in (("business.invoice_header", 1), ("business.invoice_line", 2),
                                    ("business.invoice_tax", 1), ("audit.outbox", 1)):
                cursor.execute(f"SELECT count(*) FROM {table} WHERE run_id = %s", (self.run_id,))
                self.assertEqual(cursor.fetchone(), (expected,))
        self.assertEqual(self.source.write(*self.invoice(5, invoice=26)), (2, True))
        head, records = self.source.read_outbox(self.identity)
        self.assertEqual(head, 2)
        self.assertEqual([(row["seq"], row["invoice_id"]) for row in records], [(1, 17), (2, 26)])

    def test_one_revision_per_transaction(self):
        with closing(self.source.connect("writer")) as connection, connection.cursor() as cursor:
            self.assertEqual(write_invoice(cursor, *self.invoice()), (1, True))
            with self.assertRaises(psycopg2.errors.UniqueViolation):
                write_invoice(cursor, *self.invoice(2, invoice=42))
            connection.rollback()
        self.assertEqual(self.source.read_outbox(self.identity), (0, []))
        self.assertEqual(self.source.write(*self.invoice(3, invoice=50)), (1, True))

    def test_duplicate_and_conflicting_request(self):
        self.assertEqual(self.source.write(*self.invoice()), (1, True))
        self.assertEqual(self.source.write(*self.invoice()), (1, False))
        for conflict in (self.invoice(gross=225), self.invoice(lines=(140, 60)), self.invoice(invoice=18)):
            with self.assertRaisesRegex(psycopg2.errors.UniqueViolation, "different payload"):
                self.source.write(*conflict)
        self.assertEqual(self.source.write(*self.invoice(2)), (2, True))
        head, records = self.source.read_outbox(self.identity)
        self.assertEqual(head, 2)
        self.assertEqual([row["revision_id"] for row in records], [str(UUID(int=101)), str(UUID(int=102))])

    def test_manifest_and_historical_projection(self):
        self.history()
        self.assertEqual(exporter.export(self.source, self.store, through=2), 2)
        self.assertEqual(exporter.export(self.source, self.store), 3)
        manifest = json.loads((self.store.root / manifest_name(1, 2)).read_bytes())
        self.assertEqual(manifest["row_counts"], {"transactions": 2, "headers": 2, "lines": 4, "tax": 2})
        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual((manifest["first_seq"], manifest["last_seq"]), (1, 2))
        self.assertEqual(self.store.expected(1).records["headers"].to_pylist(), [{"id": 17, "gross": 210}])
        self.assertEqual(self.store.expected(3).records["headers"].to_pylist(),
                         [{"id": 17, "gross": 315}, {"id": 22, "gross": 420}])
        self.assertEqual(self.store.expected(3).records["lines"].to_pylist(), [
            {"id": 17, "line": 1, "net": 300}, {"id": 22, "line": 1, "net": 190},
            {"id": 22, "line": 2, "net": 210},
        ])
        self.assertEqual(self.store.expected(3).records["tax"].to_pylist(), [{"id": 17, "tax": 15}, {"id": 22, "tax": 20}])
        self.assertIn(f"source={self.identity.source_id} run={self.run_id} through=3", self.store.expected(3).source)

    def test_empty_attestation_distinct_from_missing(self):
        with self.assertRaisesRegex(EvidenceError, "Missing evidence"):
            self.store.expected(0)
        self.assertEqual(exporter.export(self.source, self.store), 0)
        evidence = self.store.expected(0)
        self.assertTrue(evidence.complete)
        self.assertEqual([table.num_rows for table in evidence.records.values()], [0, 0, 0])
        with self.assertRaisesRegex(EvidenceError, "Missing evidence"):
            self.store.expected(1)
        self.source.write(*self.invoice())
        self.assertEqual(exporter.export(self.source, self.store), 1)
        self.assertEqual(self.store.expected(1).records["headers"].num_rows, 1)

    def test_interruption_and_idempotent_export(self):
        self.history()
        exporter.export(self.source, self.store, through=1)
        publish = exporter.publish_file

        def interrupt(path, content):
            if path.name == manifest_name(2, 3):
                raise InterruptedError("before manifest publication")
            publish(path, content)

        with patch.object(exporter, "publish_file", side_effect=interrupt):
            with self.assertRaisesRegex(InterruptedError, "before manifest"):
                exporter.export(self.source, self.store)
        self.assertEqual(self.store.prefix().head, 1)
        self.assertEqual(len(list(self.store.root.glob("outbox-*.jsonl"))), 2)
        with self.assertRaisesRegex(EvidenceError, "Missing evidence"):
            self.store.expected(2)
        self.assertEqual(exporter.export(self.source, self.store), 3)
        before = {file.name: (file.read_bytes(), file.stat().st_mtime_ns)
                  for file in self.store.root.iterdir() if not file.name.startswith(".")}
        self.assertEqual(exporter.export(self.source, self.store, through=1), 3)
        self.assertEqual(exporter.export(self.source, self.store), 3)
        self.assertEqual(before, {file.name: (file.read_bytes(), file.stat().st_mtime_ns)
                                  for file in self.store.root.iterdir() if not file.name.startswith(".")})

    def test_checksum_provenance_schema_and_counts(self):
        self.history()
        exporter.export(self.source, self.store)
        path = self.store.root / manifest_name(1, 3)
        original = json.loads(path.read_bytes())
        for wrong in (Identity(self.identity.source_id, str(uuid4())), Identity(str(uuid4()), self.run_id)):
            with self.assertRaisesRegex(EvidenceError, "provenance"):
                EvidenceStore(self.store.root, wrong).expected(3)
        for change, reason in (({"schema_version": 2}, "schema"), ({"row_counts": {"headers": 3}}, "row counts")):
            path.write_bytes(json_bytes({**original, **change}))
            with self.assertRaisesRegex(EvidenceError, reason):
                self.store.expected(3)
        path.write_bytes(json_bytes(original))
        with (self.store.root / original["file"]).open("ab") as data:
            data.write(b"damaged\n")
        with self.assertRaisesRegex(EvidenceError, "checksum mismatch"):
            self.store.expected(3)
        with self.assertRaisesRegex(EvidenceError, "checksum mismatch"):
            exporter.export(self.source, self.store)

    def test_missing_and_overlapping_manifest_ranges(self):
        self.history()
        exporter.export(self.source, self.store, through=1)
        exporter.export(self.source, self.store, through=2)
        exporter.export(self.source, self.store)
        middle = self.store.root / manifest_name(2, 2)
        original = middle.read_bytes()
        middle.unlink()
        self.assertEqual(self.store.expected(1).records["headers"].num_rows, 1)
        with self.assertRaisesRegex(EvidenceError, "Missing sequence range"):
            self.store.expected(3)
        with self.assertRaisesRegex(EvidenceError, "Missing sequence range"):
            exporter.export(self.source, self.store)
        middle.write_bytes(original)
        (self.store.root / manifest_name(2, 3)).write_bytes(original)
        with self.assertRaisesRegex(EvidenceError, "Conflicting evidence ranges"):
            self.store.expected(3)

    def test_source_gap_and_rewritten_published_prefix(self):
        self.history()
        exporter.export(self.source, self.store, through=1)
        with closing(self.source.connect("admin")) as connection, connection, connection.cursor() as cursor:
            cursor.execute("UPDATE audit.outbox SET request_id = %s WHERE run_id = %s AND seq = 1",
                           (str(uuid4()), self.run_id))
        with self.assertRaisesRegex(EvidenceError, "conflicts with the committed PostgreSQL prefix"):
            exporter.export(self.source, self.store)
        with closing(self.source.connect("admin")) as connection, connection, connection.cursor() as cursor:
            cursor.execute("DELETE FROM audit.outbox WHERE run_id = %s AND seq = 2", (self.run_id,))
        with self.assertRaisesRegex(EvidenceError, "Missing or duplicate committed sequences"):
            exporter.export(self.source, self.store)

    def test_iceberg_snapshot_provenance_and_cut_binding(self):
        self.history()
        exporter.export(self.source, self.store)
        root = self.root / f"iceberg-{self.run_id}"
        save_candidates(root, self.identity, {1: self.source.read_business(self.identity, 1),
                                              3: self.source.read_business(self.identity, 3)})
        path = root / "inventory.json"
        inventory = json.loads(path.read_bytes())
        for entry in inventory["tables"].values():
            entry["complete"]["2"] = entry["complete"].pop("3")
        path.write_text(json.dumps(inventory), encoding="utf-8")
        report, _ = verify_recovery(root, self.store.root, [2])
        self.assertEqual(report.verdict, "UNVERIFIABLE")
        self.assertEqual({finding.code for check in report.candidates[0].checks for finding in check.findings},
                         {"snapshot_version_mismatch"})

        other = self.source.create_run(uuid4())
        self.source.write(other.run_id, *self.invoice()[1:])
        other_store = EvidenceStore(self.root / other.run_id, other)
        exporter.export(self.source, other_store)
        inventory["identity"]["run_id"] = other.run_id
        path.write_text(json.dumps(inventory), encoding="utf-8")
        report, _ = verify_recovery(root, other_store.root, [1])
        self.assertEqual(report.verdict, "UNVERIFIABLE")
        self.assertEqual({finding.code for check in report.candidates[0].checks for finding in check.findings},
                         {"snapshot_provenance_mismatch"})


class OfflineRecoveryTests(unittest.TestCase):
    def test_offline_iceberg_recovery_and_missing_invoice(self):
        with TemporaryDirectory(prefix="aegis-offline-test-") as directory:
            root = Path(directory)
            pg_bin = postgres_bin()
            result = subprocess.run([sys.executable, "-m", "lab.m2_demo", "--prepare-only",
                                     "--output", root, "--pg-bin", pg_bin],
                                    capture_output=True, text=True, timeout=90)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("unreachable", result.stdout)
            primary = LocalPostgres(pg_bin, root / "primary")
            try:
                self.assertFalse(primary.running())
                with self.assertRaises(psycopg2.OperationalError):
                    primary.source().connect("reader")
                run_cases(root)
                omitted = json.loads((root / "omitted-invoice.json").read_bytes())["verification"]
                checks = {check["name"]: check for check in omitted["candidates"][0]["checks"]}
                self.assertEqual(checks["invoice_totals"]["status"], "PASS")
                missing = [finding["invoice_id"] for finding in checks["reference_comparison"]["findings"]
                           if finding["code"] == "missing_invoice"]
                self.assertEqual(missing, [202])
                corruption = json.loads((root / "consistent-corruption.json").read_bytes())["verification"]
                checks = {check["name"]: check["status"] for check in corruption["candidates"][0]["checks"]}
                self.assertEqual((checks["invoice_totals"], checks["synthetic_tax"], checks["reference_comparison"]),
                                 ("PASS", "PASS", "FAIL"))
            finally:
                primary.stop()
