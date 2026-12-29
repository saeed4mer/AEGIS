"""Portable release safety, observation and committed artifact checks."""
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase
from urllib.request import urlopen

from aegis.replay_ledger import open_ledger
from lab.m7_benchmark import ORACLE, TimedReader, compare, correctness, scenario, warehouse
from lab.m7_history_comparison import CASES
from lab.m7_monitor import METRICS, server


ROOT = Path(__file__).resolve().parents[1]


class BenchmarkTests(TestCase):
    def test_policy_comparison_with_real_snapshot_reads(self):
        with TemporaryDirectory() as path, warehouse(Path(path), 24, 123) as fixture:
            catalog, inventories, evidence, damaged = fixture
            for policy in "ABC":
                with self.subTest(policy=policy):
                    rows = [{"scenario": name, **compare(policy, name, TimedReader(catalog),
                                                          *scenario(name, inventories, evidence, damaged))}
                            for name in ORACLE]
                    summary = correctness(rows)
                    self.assertEqual(summary["candidates"], 14)
                    if policy == "C":
                        self.assertEqual(summary["false_accept"], 0)
                        self.assertEqual(summary["false_reject"], 0)
                        self.assertEqual(summary["unsafe_without_proof"], 0)
                        self.assertEqual(summary["incorrect_selection"], 0)
                        self.assertEqual(summary["search_incomplete"], 1)
                        self.assertEqual(summary["unverifiable"], 3)
                        indexed = {row["scenario"]: row for row in rows}
                        for name in ("missing_evidence", "damaged_evidence"):
                            self.assertEqual(indexed[name]["verdict"], "UNVERIFIABLE")
                            self.assertIsNone(indexed[name]["selected"])
                        self.assertEqual(indexed["interrupted"]["verdict"], "SEARCH_INCOMPLETE")
                    else:
                        self.assertGreater(summary["false_accept"], 0)
                        self.assertGreater(summary["unsafe_without_proof"], 0)

    def test_versioned_measurement_configuration(self):
        config = json.loads((ROOT / "benchmarks/config.json").read_text(encoding="utf-8"))
        self.assertEqual(config["schema_version"], 1)
        self.assertEqual(config["scales"][0], 1000)
        self.assertGreaterEqual(config["warmups"], 1)
        self.assertGreaterEqual(config["repetitions"], 30)
        self.assertGreater(config["native_objectives"]["rto_seconds"], 0)
        self.assertEqual(config["native_objectives"]["rpo_committed_transactions"], 0)

    def test_published_samples_match_summary_and_gates(self):
        config = json.loads((ROOT / "benchmarks/config.json").read_text(encoding="utf-8"))
        summary = json.loads((ROOT / "benchmarks/results/summary.json").read_text(encoding="utf-8"))
        with (ROOT / "benchmarks/results/samples.csv").open(newline="", encoding="utf-8") as stream:
            samples = list(csv.DictReader(stream))
        self.assertEqual(summary["config"], config)
        self.assertEqual([scale["invoices"] for scale in summary["scales"]], config["scales"])
        self.assertEqual(summary["failures"], [])
        for scale in summary["scales"]:
            for policy in "ABC":
                for name in ORACLE:
                    rows = [row for row in samples if (int(row["invoices"]), row["policy"], row["scenario"])
                            == (scale["invoices"], policy, name)]
                    self.assertEqual(len(rows), config["repetitions"] + config["warmups"])
                    self.assertEqual({int(row["repetition"]) for row in rows},
                                     set(range(-config["warmups"], config["repetitions"])))
                    if policy == "C":
                        for row in rows:
                            expected = ORACLE[name][2]
                            self.assertEqual(row["selected"], "" if expected is None else str(expected))
                            if ORACLE[name][0] == "invalid":
                                self.assertNotEqual(json.loads(row["outcomes"]).get("2"), "VERIFIED")
                self.assertEqual(scale["summary"][policy]["correctness"]["candidates"], 14)
        native = json.loads((ROOT / "benchmarks/results/native-cases.json").read_text(encoding="utf-8"))
        self.assertEqual(len(native), len(CASES) * 3)
        evidence_rows = {row["scenario"]: row for row in native if row["policy"] == "C"}
        self.assertEqual(evidence_rows.keys(), CASES.keys())
        for name, (expected, truth, proof) in CASES.items():
            row = evidence_rows[name]
            self.assertEqual(row["selected"], expected)
            if not proof:
                self.assertEqual(row["verdict"], "UNVERIFIABLE")
            if truth == "invalid":
                self.assertEqual(row["outcomes"][0], {"version": 4, "verdict": "INVALID"})
        self.assertEqual(evidence_rows["interrupted"]["verdict"], "SEARCH_INCOMPLETE")


class MonitorTests(TestCase):
    def test_http_scrape_and_missing_values(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            assessment = root / "missing.json"
            with server([assessment], root, 0) as service:
                thread = Thread(target=service.serve_forever, daemon=True)
                thread.start()
                try:
                    url = f"http://127.0.0.1:{service.server_port}/metrics"
                    with urlopen(url, timeout=5) as response:
                        body = response.read().decode()
                    self.assertIn("aegis_assessment_available 0\n", body)
                    self.assertIn("aegis_pending_transactions_available 0\n", body)
                    self.assertNotIn("\naegis_verified_cut ", body)
                    self.assertFalse((root / "replay.sqlite").exists())
                    with open_ledger(root / "replay.sqlite"):
                        pass
                    with urlopen(url, timeout=5) as response:
                        self.assertIn("aegis_ledger_available 1\n", response.read().decode())
                finally:
                    service.shutdown()
                    thread.join(timeout=5)

    def test_dashboard_uses_only_bounded_observed_metric_contract(self):
        directory = ROOT / "monitoring/grafana/dashboards"
        self.assertEqual(len(list(directory.glob("*.json"))), 1)
        dashboard = json.loads((directory / "operations.json").read_text(encoding="utf-8"))
        self.assertEqual(dashboard["uid"], "aegis-operations")
        for panel in dashboard["panels"]:
            self.assertEqual(panel["datasource"]["uid"], "aegis-prometheus")
            for target in panel["targets"]:
                metrics = [word.removeprefix("aegis_") for word in target["expr"].split()
                           if word.startswith("aegis_")]
                self.assertTrue(all(metric in METRICS for metric in metrics))
