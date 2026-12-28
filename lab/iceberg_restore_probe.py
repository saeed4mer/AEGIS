# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["numpy==2.3.5", "pyarrow==25.0.0", "pyiceberg[sql-sqlite]==0.12.0"]
# ///
"""Run with uv run iceberg_restore_probe.py or install the dependencies above.

An adversarial fixture for checking cross-table restores. The catalog, files
and snapshots are real. Replication lag is modeled by choosing which snapshots
are visible. No network replication, AWS, CDC or real taxpayer data is used.
All money is integer fils. One flat synthetic tax rate, no allowances.
This is not a PINT validator. No files survive the run.
"""
from itertools import product
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

TABLES = ("headers", "lines", "tax")
IDS = np.arange(1, 1001, dtype=np.int64)
BATCHES = range(1, 7)


def fixture(net):
    tax = net // 20
    return {
        "headers": pa.table({"id": IDS, "gross": net + tax}),
        "lines": pa.table({
            "id": IDS.repeat(2), "line": np.tile([1, 2], len(IDS)),
            "net": np.column_stack([net - 10000, np.full(len(IDS), 10000)]).ravel()
        }),
        "tax": pa.table({"id": IDS, "tax": tax}),
    }


def read_snapshot(catalog, key, snapshot_id):
    table = catalog.load_table("lab." + key)
    df = table.scan(snapshot_id=snapshot_id).to_arrow()
    keys = ["id", "line"] if key == "lines" else ["id"]
    df = df.sort_by([(k, "ascending") for k in keys])
    expected_ids = IDS.repeat(2) if key == "lines" else IDS
    np.testing.assert_array_equal(df["id"].to_numpy(), expected_ids)
    if key == "lines":
        np.testing.assert_array_equal(df["line"].to_numpy(), np.tile([1, 2], len(IDS)))
    return df


def discrepancies(frames):
    gross = frames["headers"]["gross"].to_numpy()
    net = frames["lines"]["net"].to_numpy().reshape(-1, 2).sum(axis=1)
    tax = frames["tax"]["tax"].to_numpy()
    if gross.sum() != net.sum() + tax.sum() or 20 * tax.sum() != net.sum():
        raise ValueError("Global totals disagree")
    return int(np.count_nonzero((gross != net + tax) | (20 * tax != net)))


def recover(available, source):
    # source is an independent, full test oracle. In a real outage the primary
    # may be unavailable. A production system needs separate durable evidence.
    common = set.intersection(*(set(available[k]) for k in TABLES))
    for batch in sorted(common, reverse=True):
        frames = {k: available[k][batch] for k in TABLES}
        if batch not in source:
            continue
        if all(frames[k].equals(source[batch][k]) for k in TABLES):
            return batch
    return None


def run(directory):
    catalog = SqlCatalog("lab", uri="sqlite:///:memory:", warehouse="file://" + directory)
    catalog.create_namespace("lab")
    rng = np.random.default_rng(123)
    source, snapshots = {}, {k: {} for k in TABLES}

    def commit(k, df, batch):
        name = "lab." + k
        exists = catalog.table_exists(name)
        table = catalog.load_table(name) if exists else catalog.create_table(name, schema=df.schema)
        write = table.overwrite if exists else table.append
        write(df, snapshot_properties={"batch": str(batch)})
        return table.current_snapshot().snapshot_id

    for batch in BATCHES:
        # Deliberately reassign amounts while holding portfolio totals fixed.
        net = rng.permutation(IDS + 500) * 100
        source[batch] = fixture(net)
        for k in TABLES:
            snapshots[k][batch] = commit(k, source[batch][k], batch)

    # Cache all 18 actual Iceberg reads for the exhaustive combination test.
    saved = {k: {b: read_snapshot(catalog, k, sid) for b, sid in batches.items()}
             for k, batches in snapshots.items()}
    bad = total = failed = 0
    for versions in product(BATCHES, repeat=3):
        available = {k: {b: df for b, df in saved[k].items() if b <= v}
                     for k, v in zip(TABLES, versions)}
        latest = {k: available[k][v] for k, v in zip(TABLES, versions)}
        differences = discrepancies(latest)
        total += 1
        bad += int(differences > 0)
        choice = recover(available, source)
        failed += int(choice != min(versions))
        if versions == (6, 5, 6):
            gross = latest["headers"]["gross"].to_numpy().sum()
            print(f"6/5/6: AED {gross/100:,.2f}, {differences} mismatches, chose batch {choice}")
    print(f"{total} combinations passed global checks, {bad} failed per-invoice checks.")
    print(f"Incorrect choices against known latest common good batch: {failed}")
    if (total, bad, failed) != (216, 210, 0):
        raise RuntimeError("Unexpected recovery result")

    # All three tables agree internally but amounts for two invoices are swapped.
    # Only the source oracle can see the wrong assignment in this test.
    expected = rng.permutation(IDS + 500) * 100
    source[7] = fixture(expected)
    altered = expected.copy()
    altered[[0, 1]] = altered[[1, 0]]
    for k, df in fixture(altered).items():
        saved[k][7] = read_snapshot(catalog, k, commit(k, df, 7))
    internal = discrepancies({k: saved[k][7] for k in TABLES})
    choice = recover(saved, source)
    print(f"Altered batch 7: {internal} internal mismatches, source comparison chose {choice}")
    if internal or choice != 6 or recover(saved, {}) is not None:
        raise RuntimeError("Expected fallback to batch 6 and refusal without evidence")
    print("Missing independent source evidence: refused to certify.")


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        run(temp)
