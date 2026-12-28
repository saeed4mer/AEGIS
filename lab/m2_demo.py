"""Prepare separate PostgreSQL exports and run the M2 outage scenarios."""

import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
from shutil import copytree
import socket
from subprocess import run
import sys
from uuid import UUID, uuid4

import psycopg2

from aegis.m2.exporter import export
from aegis.m2.recovery import CUT_PROPERTY, open_catalog, snapshot_provenance
from aegis.m2.store import EvidenceStore, arrow_tables, manifest_name
from lab.aegis_postgres import LocalPostgres


CASES = {
    "clean-offline": ("clean", "evidence", 3, "VERIFIED", 3, set()),
    "consistent-corruption": ("corrupted", "evidence", 3, "INVALID", None, {"conflicting_amount"}),
    "omitted-invoice": ("omitted", "evidence", 3, "INVALID", None, {"missing_invoice"}),
    "missing-evidence": ("clean", "absent-evidence", 3, "UNVERIFIABLE", None, {"missing_evidence"}),
    "corrupted-evidence": ("clean", "damaged-evidence", 3, "UNVERIFIABLE", None, {"missing_evidence"}),
    "older-proven-point": ("clean", "earlier-evidence", None, "VERIFIED", 2, {"missing_evidence"}),
}


def save_candidates(root, identity, versions):
    root.mkdir()
    catalog = open_catalog(root)
    histories = {}
    try:
        catalog.create_namespace("recovery")
        for cut, rows in sorted(versions.items()):
            for role, frame in arrow_tables(rows).items():
                name = f"recovery.{role}"
                properties = {**snapshot_provenance(identity), CUT_PROPERTY: str(cut)}
                if role not in histories:
                    table = catalog.create_table(name, schema=frame.schema)
                    histories[role] = {"table": name, "complete": {}, "intermediate": []}
                    table.append(frame, snapshot_properties=properties)
                else:
                    table = catalog.load_table(name)
                    table.overwrite(frame, snapshot_properties=properties)
                histories[role]["complete"][cut] = str(table.current_snapshot().snapshot_id)
                histories[role]["intermediate"] = [str(s.snapshot_id) for s in table.snapshots()
                                                   if s.summary.operation.value == "delete"]
    finally:
        catalog.engine.dispose()
    (root / "inventory.json").write_text(json.dumps({"identity": asdict(identity), "tables": histories}, indent=2),
                                        encoding="utf-8")


def prepare(root, pg_bin):
    lab = LocalPostgres(pg_bin, root / "primary")
    lab.initialize()
    try:
        source = lab.source()
        identity = source.create_run(uuid4())
        first = (UUID(int=11), UUID(int=1011), 101, 2100, [1200, 800], 100)
        first_result = source.write(identity.run_id, *first)
        duplicate = source.write(identity.run_id, *first)
        try:
            source.write(identity.run_id, first[0], *first[1:-1], 101)
        except psycopg2.errors.UniqueViolation:
            conflict = "rejected"
        else:
            raise RuntimeError("Conflicting request was accepted")
        try:
            source.write(identity.run_id, UUID(int=12), UUID(int=1012), 303, 6300, [3000, None], 300)
        except psycopg2.errors.NotNullViolation:
            rollback = "rolled back"
        else:
            raise RuntimeError("Partial transaction was accepted")
        second = source.write(identity.run_id, UUID(int=13), UUID(int=1013), 202, 4200, [2200, 1800], 200)
        store = EvidenceStore(root / "evidence", identity)
        initial_checkpoint = export(source, store)
        copytree(store.root, root / "earlier-evidence")
        early = source.read_business(identity, 2)

        third = source.write(identity.run_id, UUID(int=14), UUID(int=1014), 101, 3150, [1000, 2000], 150)
        latest_checkpoint = export(source, store)
        repeat_checkpoint = export(source, store)
        actual = source.read_business(identity, 3)
        if (first_result, duplicate, second, third, initial_checkpoint, latest_checkpoint, repeat_checkpoint) != (
            (1, True), (1, False), (2, True), (3, True), 2, 3, 3
        ):
            raise RuntimeError("Unexpected source transactions or export checkpoints")
        save_candidates(root / "clean", identity, {2: early, 3: actual})
        swapped = {role: [dict(row, id={101: 202, 202: 101}[row["id"]]) for row in rows]
                   for role, rows in actual.items()}
        save_candidates(root / "corrupted", identity, {3: swapped})
        omitted = {role: [row for row in rows if row["id"] != 202] for role, rows in actual.items()}
        save_candidates(root / "omitted", identity, {3: omitted})
        damaged = root / "damaged-evidence"
        copytree(store.root, damaged)
        manifest = json.loads((damaged / manifest_name(3, 3)).read_bytes())
        with (damaged / manifest["file"]).open("ab") as payload:
            payload.write(b"damaged\n")
        print(f"PostgreSQL writes {first_result}, retry {duplicate}, conflict {conflict}, partial write {rollback}, "
              f"next commits {second}, {third}")
        print(f"Export checkpoint {initial_checkpoint} -> {latest_checkpoint}, repeated export {repeat_checkpoint}")
    finally:
        lab.stop()

    with socket.socket() as probe:
        probe.settimeout(3)
        outage = not lab.running() and probe.connect_ex(("127.0.0.1", source.port)) != 0
    if not outage:
        raise RuntimeError("Dedicated source is still reachable")
    print(f"Dedicated PostgreSQL stopped and loopback port {source.port} unreachable")


def run_cases(root):
    for name, (recovery, evidence, cut, verdict, selected, expected_codes) in CASES.items():
        command = [sys.executable, "-m", "aegis.m2.recovery", "--recovery", root / recovery,
                   "--evidence", root / evidence]
        if cut is not None:
            command.extend(("--cut", str(cut)))
        environment = {key: value for key, value in os.environ.items() if not key.upper().startswith("PG")}
        result = run(command, env=environment, capture_output=True, text=True, timeout=60)
        if result.returncode != (0 if verdict == "VERIFIED" else 2):
            raise RuntimeError(f"Unexpected verifier exit for {name}:\n{result.stdout}\n{result.stderr}")
        payload = json.loads(result.stdout)
        report = payload["verification"]
        version = report["selected"]["version"] if report["selected"] else None
        codes = {finding["code"] for candidate in report["candidates"]
                 for check in candidate["checks"] for finding in check["findings"]}
        if (report["verdict"], version, report["release_status"]) != (verdict, selected, "HELD") or not expected_codes <= codes:
            raise RuntimeError(f"Unexpected verifier result for {name}:\n{result.stdout}")
        if name == "corrupted-evidence" and "checksum mismatch" not in payload["evidence_issues"].get("3", ""):
            raise RuntimeError("The damaged payload did not produce a checksum error")
        (root / f"{name}.json").write_text(result.stdout, encoding="utf-8")
        attempts = ", ".join(f"{candidate['version']} {candidate['verdict']}" for candidate in report["candidates"])
        print(f"{name} | {verdict} | selected {version if version is not None else 'none'} | "
              f"cuts {attempts} | release HELD")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--prepare-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.prepare_only:
        prepare(args.output, args.pg_bin)
    else:
        args.output.mkdir(parents=True)
        run([sys.executable, "-m", "lab.m2_demo", "--prepare-only", "--output", args.output,
             "--pg-bin", args.pg_bin], check=True)
        run_cases(args.output)


if __name__ == "__main__":
    main()
