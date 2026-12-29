"""Measure three verification policies over identical pinned synthetic Iceberg inputs."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import contextmanager
from dataclasses import replace
from importlib.metadata import version
import json
from math import ceil
from pathlib import Path
import platform
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from unittest.mock import patch
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog

from aegis import planner
from aegis.m2.exporter import publish_file
from aegis.models import Evidence, FIELDS, TableHistory
from aegis.reporting import Verdict
from aegis.snapshots import IcebergReader, SnapshotReadError
from aegis.validation import validate_records


# The scenario design fixes the oracle independently of the policy outputs.
# Verdict truth of the newest input, mandatory proof, newest provable cut.
ORACLE = {
    "clean": ("valid", True, 2),
    "mixed": ("invalid", False, 1),
    "line_swap": ("invalid", True, None),
    "consistent_swap": ("invalid", True, None),
    "omission": ("invalid", True, None),
    "missing_evidence": ("valid", False, None),
    "damaged_evidence": ("valid", False, None),
    "missing_snapshot": ("unknown", False, 1),
    "fallback": ("invalid", True, 1),
    "interrupted": ("invalid", True, None),
}


def frames(ids, net):
    return {
        "headers": pa.table({"id": ids, "gross": net + net // 20}),
        "lines": pa.table({"id": ids.repeat(2), "line": np.tile([1, 2], len(ids)),
                           "net": np.column_stack([net - 10000, np.full_like(net, 10000)]).ravel()}),
        "tax": pa.table({"id": ids, "tax": net // 20}),
    }


@contextmanager
def warehouse(root, size, seed):
    cat = SqlCatalog("m7", uri="sqlite:///:memory:", warehouse=root.as_posix())
    try:
        rng = np.random.default_rng(seed)
        ids = np.arange(1, size + 1, dtype=np.int64)
        first, second = (rng.permutation(ids + 500) * 100 for _ in range(2))
        canonical = {1: frames(ids, first), 2: frames(ids, second)}
        swapped = second.copy()
        swapped[[0, 1]] = swapped[[1, 0]]
        altered = frames(ids, swapped)
        omitted = frames(ids[1:], second[1:])
        cat.create_namespace("bench")
        inventories = {}
        for variant, records in {
            "clean": canonical[2], "line_swap": {**canonical[2], "lines": altered["lines"]},
            "consistent_swap": altered, "omission": omitted,
        }.items():
            histories = {}
            for role in FIELDS:
                name = f"bench.{variant}_{role}"
                table = cat.create_table(name, schema=records[role].schema)
                table.append(canonical[1][role], snapshot_properties={"batch": "1"})
                prior = table.current_snapshot().snapshot_id
                table.overwrite(records[role], snapshot_properties={"batch": "2"})
                histories[role] = TableHistory(name, {1: prior, 2: table.current_snapshot().snapshot_id},
                                               version_property="batch")
            inventories[variant] = histories
        evidence = {cut: Evidence("synthetic source copy", data, complete=True)
                    for cut, data in canonical.items()}
        damaged = Evidence("damaged source copy", {**canonical[2], "tax": canonical[2]["tax"].slice(1)}, True)
        yield cat, inventories, evidence, damaged
    finally:
        cat.engine.dispose()


def scenario(name, inventories, evidence, damaged):
    variant = {"fallback": "consistent_swap", "interrupted": "consistent_swap"}.get(name, name)
    history = inventories.get(variant, inventories["clean"])
    if name in ("mixed", "missing_snapshot"):
        role = "lines"
        line = history[role]
        mapping = {1: line.complete[1]} if name == "mixed" else {**line.complete, 2: 0}
        history = {**history, role: replace(line, complete=mapping)}
    if name not in ("mixed", "missing_snapshot", "fallback", "interrupted"):
        history = {role: replace(item, complete={2: item.complete[2]}) for role, item in history.items()}
    proof = {cut: item for cut, item in evidence.items() if name != "missing_evidence"}
    if name == "damaged_evidence":
        proof = {**proof, 2: damaged}
    return history, proof, 1 if name == "interrupted" else None


class TimedReader(IcebergReader):
    def __init__(self, catalog):
        super().__init__(catalog)
        self.seconds = 0.0

    def read(self, ref, history):
        start = perf_counter()
        try:
            return super().read(ref, history)
        finally:
            self.seconds += perf_counter() - start


def baseline(policy, data):
    if policy == "A":
        # Relative role counts and the original portfolio equations, with no external counts.
        n = len(data["headers"])
        gross, net, tax = (pc.sum(data[role][FIELDS[role][-1]]).as_py()
                           for role in FIELDS)
        valid = (n > 0 and len(data["tax"]) == n and len(data["lines"]) == 2 * n
                 and gross == net + tax and net == 20 * tax)
    else:
        records, checks = validate_records(data)
        expected_lines = {(invoice, slot) for invoice, in records["headers"] for slot in (1, 2)}
        valid = all(check.status == "PASS" for check in checks) and records["lines"].keys() == expected_lines
    return Verdict.VERIFIED if valid else Verdict.INVALID


def baseline_search(policy, reader, history, budget):
    latest = {role: max(item.complete) for role, item in history.items()}
    common = set.intersection(*(set(item.complete) for item in history.values()))
    choices = [(cut, {role: cut for role in history}) for cut in sorted(common, reverse=True)]
    if len(set(latest.values())) > 1:
        choices.insert(0, (max(latest.values()), latest))
    outcomes = {}
    for rank, cuts in choices:
        if budget is not None and len(outcomes) >= budget:
            return Verdict.SEARCH_INCOMPLETE, None, outcomes
        try:
            data = {role: reader.read(history[role].ref(cut), history[role]) for role, cut in cuts.items()}
        except SnapshotReadError:
            verdict = Verdict.UNVERIFIABLE
        else:
            verdict = baseline(policy, data)
        outcomes[rank] = verdict
        if verdict == Verdict.VERIFIED:
            return verdict, rank, outcomes
    return (Verdict.UNVERIFIABLE if Verdict.UNVERIFIABLE in outcomes.values() else Verdict.INVALID,
            None, outcomes)


def compare(policy, name, reader, history, proof, budget):
    comparison = 0.0

    def timed_compare(*args):
        nonlocal comparison
        start = perf_counter()
        try:
            return original(*args)
        finally:
            comparison += perf_counter() - start

    started, cpu = perf_counter(), process_time()
    if policy == "C":
        original = planner.compare_records
        with patch.object(planner, "compare_records", timed_compare):
            report = planner.verify(name, reader, history, proof, max_candidates=budget)
        outcomes = {item.version: item.verdict for item in report.candidates}
        if report.observed is not None:
            outcomes[2] = report.observed.verdict
        verdict, selected = report.verdict, report.selected.version if report.selected else None
        search = report.verification_seconds
    else:
        start = perf_counter()
        verdict, selected, outcomes = baseline_search(policy, reader, history, budget)
        search = perf_counter() - start
    return {"verdict": verdict, "selected": selected, "outcomes": outcomes,
            "latency_seconds": perf_counter() - started, "cpu_seconds": process_time() - cpu,
            "search_seconds": search, "snapshot_read_seconds": reader.seconds,
            "evidence_comparison_seconds": comparison if policy == "C" else None}


def peak_rss_bytes():
    import sys
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes
        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("faults", wintypes.DWORD)] + [
                (name, ctypes.c_size_t) for name in
                ("peak", "working", "peak_paged", "paged", "peak_nonpaged", "nonpaged", "page", "peak_page")]
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        with_handle = ctypes.windll.kernel32.GetCurrentProcess
        with_handle.restype = wintypes.HANDLE
        query = ctypes.windll.psapi.GetProcessMemoryInfo
        query.argtypes = (wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD)
        return int(counters.peak) if query(with_handle(), ctypes.byref(counters), counters.cb) else None
    import resource
    factor = 1 if sys.platform == "darwin" else 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * factor


def correctness(rows):
    counts = Counter()
    for row in rows:
        name = row["scenario"]
        truth, proof, expected = ORACLE[name]
        selected = row["selected"]
        counts["scenarios"] += 1
        counts["incorrect_selection"] += selected != expected
        counts["stale_selection"] += selected is not None and expected is not None and selected < expected
        counts["search_incomplete"] += row["verdict"] == Verdict.SEARCH_INCOMPLETE
        counts["unsafe_without_proof"] += selected == 2 and not proof
        for cut in ([2, 1] if name in ("mixed", "missing_snapshot", "fallback", "interrupted") else [2]):
            status = row["outcomes"].get(cut)
            kind = truth if cut == 2 else "valid"
            counts["candidates"] += 1
            counts["known_" + kind] += 1
            counts["false_accept"] += kind == "invalid" and status == Verdict.VERIFIED
            counts["false_reject"] += kind == "valid" and status == Verdict.INVALID
            counts["unverifiable"] += status == Verdict.UNVERIFIABLE
            counts["not_evaluated"] += status is None
    return {**counts, "false_accept_rate": counts["false_accept"] / counts["known_invalid"],
            "false_reject_rate": counts["false_reject"] / counts["known_valid"]}


def benchmark(config, size, root):
    rows = []
    with warehouse(root, size, config["seed"]) as (cat, inventories, evidence, damaged):
        files = [item for item in root.rglob("*") if item.is_file()]
        footprint = {"files": len(files), "bytes": sum(item.stat().st_size for item in files),
                     "parquet_files": sum(item.suffix == ".parquet" for item in files)}
        warmups = config["warmups"]
        for name in ORACLE:
            history, proof, budget = scenario(name, inventories, evidence, damaged)
            for repetition in range(-warmups, config["repetitions"]):
                # Rotate the order to balance sequential filesystem/cache effects.
                order = "ABC"[(repetition + warmups) % 3:] + "ABC"[:(repetition + warmups) % 3]
                for policy in order:
                    result = compare(policy, name, TimedReader(cat), history, proof, budget)
                    rows.append({"scenario": name, "policy": policy, "repetition": repetition, **result})
    summary = {}
    for policy in "ABC":
        applicable = [row for row in rows if row["policy"] == policy]
        timings = {}
        for name in ORACLE:
            samples = [row for row in applicable if row["scenario"] == name and row["repetition"] >= 0]
            timings[name] = {}
            for key in ("latency_seconds", "cpu_seconds", "search_seconds", "snapshot_read_seconds",
                        "evidence_comparison_seconds"):
                values = sorted(row[key] for row in samples if row[key] is not None)
                if values:
                    timings[name][key] = {"median": median(values), "p95": values[ceil(.95 * len(values)) - 1]}
        subset = [row for row in applicable if row["repetition"] == 0]
        summary[policy] = {"correctness": correctness(subset), "by_scenario": timings}
        if policy == "C":
            for repetition in range(-warmups, config["repetitions"]):
                metrics = correctness([row for row in applicable if row["repetition"] == repetition])
                if any(metrics[key] for key in ("false_accept", "false_reject", "unsafe_without_proof",
                                                "incorrect_selection")):
                    raise RuntimeError(f"Independent evidence acceptance gate failed: {metrics}")
    return {"invoices": size, "stored_fixture": footprint, "bytes_read": None,
            "process_lifetime_peak_rss_bytes": peak_rss_bytes(), "summary": summary, "samples": rows}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("benchmarks/config.json"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scale", type=int)
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink():
        parser.error("Choose a fresh raw output path")
    config = json.loads(args.config.read_text(encoding="utf-8"))
    results = {"config": config, "python": platform.python_version(), "platform": platform.platform(),
               "processor": platform.processor(), "packages": {name: version(name) for name in
               ("numpy", "pyarrow", "pyiceberg")}, "cache": "Application scan cache disabled; OS cache uncontrolled",
               "scales": [], "failures": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for size in ([args.scale] if args.scale else config["scales"]):
        try:
            with TemporaryDirectory(prefix="aegis-m7-", dir=args.output.parent.resolve()) as path:
                results["scales"].append(benchmark(config, size, Path(path)))
        except (Exception, KeyboardInterrupt) as error:
            results["failures"].append({"invoices": size, "error": str(error) or type(error).__name__})
            failed = args.output.with_name(f"{args.output.stem}.failed-{uuid4().hex}.json")
            publish_file(failed, (json.dumps(results, allow_nan=False) + "\n").encode())
            raise
    publish_file(args.output, (json.dumps(results, separators=(",", ":"), allow_nan=False) + "\n").encode())


if __name__ == "__main__":
    main()
