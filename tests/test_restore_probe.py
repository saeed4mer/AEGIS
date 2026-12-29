"""Regression coverage for the unchanged M0 probe and its Iceberg storage."""

from contextlib import redirect_stdout
from io import StringIO
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from lab import iceberg_restore_probe as probe


class RestoreProbeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        warehouse = cls.enterClassContext(TemporaryDirectory())
        output = StringIO()
        with redirect_stdout(output), patch.object(
            probe, "read_snapshot", wraps=probe.read_snapshot
        ) as read_snapshot:
            try:
                probe.run(warehouse)
            finally:
                if read_snapshot.call_args:
                    cls.addClassCleanup(read_snapshot.call_args.args[0].engine.dispose)
        cls.output_lines = output.getvalue().splitlines()
        cls.snapshot_reads = [call.args for call in read_snapshot.call_args_list]

    def test_reference_outcomes(self):
        self.assertEqual(
            self.output_lines,
            [
                "6/5/6: AED 1,050,525.00, 999 mismatches, chose batch 5",
                "216 combinations passed global checks, 210 failed per-invoice checks.",
                "Incorrect choices against known latest common good batch: 0",
                "Altered batch 7: 0 internal mismatches, source comparison chose 6",
                "Missing independent source evidence: refused to certify.",
            ],
        )

    def test_reads_real_iceberg_snapshots(self):
        expected_rows = {"headers": 1000, "lines": 2000, "tax": 1000}
        self.assertEqual(len(self.snapshot_reads), 21)
        catalog = self.snapshot_reads[0][0]

        for key, row_count in expected_rows.items():
            table = catalog.load_table(f"lab.{key}")
            historical_ids = [
                sid for _, name, sid in self.snapshot_reads[:18] if name == key
            ]
            corruption_ids = [
                sid for _, name, sid in self.snapshot_reads[18:] if name == key
            ]
            self.assertEqual(len(set(historical_ids)), 6)
            self.assertEqual(len(corruption_ids), 1)
            self.assertTrue(table.io.new_input(table.metadata_location).exists())

            history = sorted(table.snapshots(), key=lambda s: s.sequence_number)
            # PyIceberg implements each full overwrite as a delete and an append.
            expected_history = [(1, "append")]
            for batch in range(2, 8):
                expected_history.extend([(batch, "delete"), (batch, "append")])
            self.assertEqual(
                [(int(s.summary["batch"]), s.summary.operation.value) for s in history],
                expected_history,
            )
            parent_id = None
            for snapshot in history:
                self.assertEqual(snapshot.parent_snapshot_id, parent_id)
                self.assertTrue(table.io.new_input(snapshot.manifest_list).exists())
                parent_id = snapshot.snapshot_id

            read_ids = historical_ids + corruption_ids
            self.assertEqual(
                read_ids,
                [s.snapshot_id for s in history if s.summary.operation.value == "append"],
            )
            for batch, snapshot_id in enumerate(read_ids, start=1):
                with self.subTest(table=key, batch=batch):
                    scan = table.scan(snapshot_id=snapshot_id)
                    files = [task.file for task in scan.plan_files()]
                    self.assertTrue(files)
                    for data_file in files:
                        self.assertEqual(data_file.file_format.value, "PARQUET")
                        self.assertTrue(table.io.new_input(data_file.file_path).exists())
                    self.assertEqual(scan.to_arrow().num_rows, row_count)
