"""Safety gates from the independent M7 audit. All fixtures here are portable."""

from contextlib import redirect_stderr
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
from uuid import UUID

from aegis.history import Candidate, TABLES, verify
from aegis.m2.store import EvidenceStore, Identity, json_bytes
from aegis.recovery import assess, digest
from aegis.replay_ledger import open_ledger
from aegis.reporting import Evaluation, Verdict
from lab import m7_benchmark, m7_publish_benchmarks
from lab.aegis_postgres import LocalPostgres
from lab.m6_recovery import Operation


class SearchTests(TestCase):
    def test_terminal_verdicts_and_fallback_in_both_searches(self):
        store = EvidenceStore(self.enterContext(TemporaryDirectory()), Identity(str(UUID(int=1)), str(UUID(int=2))))
        invalid, unknown, ok = Verdict.INVALID, Verdict.UNVERIFIABLE, Verdict.VERIFIED
        for sequence, expected in [([], unknown), ([invalid, unknown], unknown), ([unknown, invalid], unknown),
                                   ([invalid, invalid], invalid), ([invalid, ok], ok), ([unknown, ok], ok)]:
            with self.subTest(sequence=sequence):
                def results():
                    return [(Evaluation(cut, {}, status, "AVAILABLE", []), {}) for cut, status in
                            zip((4, 2), sequence)]

                candidates = [Candidate(item.version, {}) for item, _ in results()]
                with patch("aegis.history.evaluate", side_effect=results()):
                    history = verify(None, "", "", store, {}, candidates, catalog_uri="")
                recovery = assess("run", "test", [{"through": c.through} for c in candidates],
                                  Mock(side_effect=results()), store, {}, None, {"passed": True})
                for report in (history, recovery):
                    self.assertEqual(report["verdict"], expected)
                    self.assertEqual(report["selected"] and report["selected"]["version"], 2 if expected == ok else None)
        with patch("aegis.history.evaluate", side_effect=KeyboardInterrupt):
            stopped = verify(None, "", "", store, {}, [Candidate(1, {})], catalog_uri="")
            self.assertEqual(stopped["verdict"], Verdict.SEARCH_INCOMPLETE)
            self.assertIsNone(stopped["selected"])
        stopped = assess("run", "test", [{"through": 2}], Mock(side_effect=KeyboardInterrupt),
                         store, {}, None, {"passed": True})
        self.assertEqual(stopped["verdict"], Verdict.SEARCH_INCOMPLETE)


class ManifestTests(TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.ledger = self.enterContext(open_ledger(root / "ledger.sqlite"))
        self.op = Operation(None, self.ledger, None, None, None, None, {})
        self.report = {"report_id": "test", "source_run": {"source_id": "source", "run_id": "run"},
                       "selected_cut": 2, "recovery_run_id": "recovery", "warehouse": "s3://test",
                       "catalog": "local", "namespace": "restored", "evidence": {"validated_through": 4},
                       "provenance": {"capture_sha256": "test"}, "latest_invoice_projection": {}, "logical_history": {},
                       "pins": {role: {"table": name, "snapshot_id": "11", "schema_id": 1, "table_uuid": role}
                                for role, name in TABLES.items()}}
        self.op.validate_report = Mock(return_value=self.report)
        self.manifest = self.op.approve("test", "operator")

    def damage(self, field, value):
        with self.ledger.db:
            self.ledger.db.execute("UPDATE manifests SET body=? WHERE id=?",
                                   (json_bytes({**self.manifest, field: value}).decode(), self.manifest["manifest_id"]))

    def test_active_body_and_identity_are_checked_together(self):
        self.assertEqual(self.op.read_active()["manifest"], self.manifest)
        for field, value in (("verified_cut", 99), ("manifest_id", "wrong"), ("tables", {})):
            self.damage(field, value)
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.op.read_active()

    def test_corrupt_previous_manifest_is_never_reactivated(self):
        self.report["selected_cut"] = 4
        self.report["report_id"] = "next"
        current = self.op.approve("next", "operator")
        self.damage("verified_cut", 99)
        with self.assertRaises(ValueError):
            self.op.rollback("operator")
        self.assertEqual(self.ledger.active()["manifest"], current)

    def test_new_digest_does_not_authorize_substitution_for_the_same_report(self):
        tables = deepcopy(self.manifest["tables"])
        tables["tax"]["snapshot_id"] = "12"
        for field, value in (("tables", tables), ("source_run", {}), ("recovery_run_id", "other"),
                             ("warehouse", "other"), ("catalog", "other"), ("namespace", "other"),
                             ("verified_cut", 4), ("evidence", {}), ("provenance", {})):
            changed = {**self.manifest, field: value}
            changed.pop("manifest_id")
            self.ledger.activate({**changed, "manifest_id": digest(changed)}, "operator", "approve")
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.op.read_active()
        before = self.ledger.active()
        with self.assertRaises(ValueError):
            self.op.rollback("operator")
        self.assertEqual(self.ledger.active(), before)


class OutputTests(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.raw = self.root / "raw.json"
        self.published = self.root / "published"
        self.enterContext(redirect_stderr(StringIO()))

    def test_raw_and_published_sentinels(self):
        self.raw.write_bytes(b'{"scales":[{"samples":[],"invoices":1}],"failures":[]}')
        original = self.raw.read_bytes()
        self.published.mkdir()
        for name in ("summary.json", "samples.csv"):
            (self.published / name).write_bytes(b"sentinel")
        with patch("sys.argv", ["measure", "--output", str(self.raw)]), patch.object(m7_benchmark, "benchmark", return_value={}) as run:
            with self.assertRaises(SystemExit):
                m7_benchmark.main()
            run.assert_not_called()
        with patch("sys.argv", ["publish", str(self.raw), str(self.published)]), self.assertRaises(SystemExit):
            m7_publish_benchmarks.main()
        self.assertEqual(original, self.raw.read_bytes())
        for name in ("summary.json", "samples.csv"):
            self.assertEqual((self.published / name).read_bytes(), b"sentinel")

    def test_interrupted_second_scale_has_separate_unpublishable_evidence(self):
        config = self.root / "config.json"
        config.write_text('{"scales":[1,2]}')
        with patch("sys.argv", ["measure", "--config", str(config), "--output", str(self.raw)]), \
                patch.object(m7_benchmark, "benchmark", side_effect=[{"invoices": 1}, KeyboardInterrupt]):
            with self.assertRaises(KeyboardInterrupt):
                m7_benchmark.main()
        self.assertFalse(self.raw.exists())
        failed, = self.root.glob("raw.failed-*.json")
        self.assertEqual(json.loads(failed.read_bytes())["failures"][0]["invoices"], 2)
        with patch("sys.argv", ["publish", str(failed), str(self.published)]), self.assertRaises(SystemExit):
            m7_publish_benchmarks.main()
        self.assertFalse(self.published.exists())

    def test_failed_csv_does_not_publish_partial_directory(self):
        self.raw.write_bytes(b'{"scales":[{"samples":[{}],"invoices":1}],"failures":[]}')
        with patch("sys.argv", ["publish", str(self.raw), str(self.published)]), self.assertRaises(KeyError):
            m7_publish_benchmarks.main()
        self.assertFalse(self.published.exists())

    def test_postgres_child_uses_bin_directory_and_absolute_data_path(self):
        cluster = LocalPostgres(self.root, self.root / "private")
        cluster.root.mkdir()
        with patch("lab.aegis_postgres.run", return_value=Mock(returncode=0)) as launch:
            cluster._command("initdb", "-D", cluster.data)
        self.assertEqual(launch.call_args.kwargs["cwd"], cluster.bin_dir)
        self.assertEqual(launch.call_args.args[0][-1], str(cluster.data))
