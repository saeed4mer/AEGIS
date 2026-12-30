"""Run or independently assess the native AEGIS disaster recovery laboratory."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
from functools import partial
import json
import os
from shutil import copy2
import socket
from subprocess import TimeoutExpired, run
import sys
from time import monotonic
from urllib.parse import urlsplit

from aegis.history import TABLES, inventory_candidate, make_pin, read_schema
from aegis.history_coverage import CHANNELS, examine
from aegis.m2.store import EvidenceStore, Identity
from aegis.recovery import (
    assess, binding, digest, evaluate_restored, file_digests, object_key, record_fingerprint,
    route_s3, schema_fields, snapshot_objects,
)
from lab.aegis_cdc import Lab, add_lab_arguments
from lab.m3a_verify import require, tree_size
from lab.m4a_services import PRIMARY, REST, S3, WAREHOUSE, catalog, lakehouse, object_store, verification_keys
from lab.m4a_verify import resource_sample
from lab.m4b_stream import HistoryWorker, await_input, capture_closed, ensure_tables, ensure_topics, read, save
from lab.m4b_verify import await_cut, broker, collect, encoded, make_spec, produce, source_conflicts, stage_source
from lab.m5_faults import SCENARIOS, RecoveryRun, transform


CUTS = (2, 4)
EXIT = {"VERIFIED": 0, "INVALID": 2, "UNVERIFIABLE": 2, "SEARCH_INCOMPLETE": 3}


def write_primary(lab, workspace, keys, service, scenarios, store):
    baseline = collect(lab, lab.prefix, "baseline")
    revisions = collect(lab, lab.prefix, "revisions")
    upstream = collect(lab, lab.prefix, "dlq")
    require(len(baseline) == 4 and len(revisions) == 3, "M3 stream did not deliver the four committed revisions")
    prefix = lab.prefix + ".m5"
    ensure_topics(lab, prefix, CHANNELS)
    produce(lab, prefix, "dlq", upstream)
    primary = catalog(keys, WAREHOUSE)
    namespace = "invoice_history"
    ensure_tables(primary, namespace)
    spec = make_spec(lab, workspace, store.identity, namespace, prefix, len(baseline))
    writer = HistoryWorker(lab, workspace, keys, spec)
    candidates = {}
    with writer.run("primary"):
        produce(lab, prefix, "baseline", baseline)
        previous = 0
        for cut in CUTS:
            produce(lab, prefix, "revisions", revisions[previous:cut - 1])
            ids = await_cut(primary, spec, cut, worker=writer)
            candidates[cut] = inventory_candidate(primary, namespace, store.identity, cut, ids)
            previous = cut - 1
        checkpoint = writer.checkpoint_after("EMIT 4")
        await_input(lab, writer, baseline=len(baseline), revisions=len(revisions))
        processes = {
            name: {"pid": pid, **resource_sample(pid)}
            for name, pid in (("kafka", lab.broker.pid), ("history_flink", writer.process.pid),
                              ("primary_seaweedfs", service["pid"]))
        }
    clean = capture_closed(lab, spec, CUTS[-1])
    require(not any(examine(clean, store, CUTS[-1])), "Clean primary capture failed independent checks")
    captures = {"clean": clean}
    faults = {}
    if "writer-conflict" in scenarios:
        conflict = json.loads(revisions[1][1])
        conflict["line_nets"][0] += 20
        conflict["gross"] += 21
        conflict["tax"] += 1
        with writer.run("writer-conflict", restore=checkpoint):
            processes["restored_history_flink"] = {"pid": writer.process.pid, **resource_sample(writer.process.pid)}
            produce(lab, prefix, "revisions", [encoded(conflict)])
            writer.wait_log("QUARANTINE revision_conflict 3")
            await_input(lab, writer, baseline=len(baseline), revisions=len(revisions) + 1)
        captures["writer-conflict"] = capture_closed(lab, spec, CUTS[-1])
        faults["writer-conflict"] = {"operation": "send_conflicting_revision_to_restored_flink", "seq": 3,
                                     "input_offset": len(revisions), "checkpoint": str(checkpoint)}
    if "upstream-conflict" in scenarios:
        _, unknown = source_conflicts(lab, baseline)
        produce(lab, prefix, "dlq", [unknown])
        captures["upstream-conflict"] = capture_closed(lab, spec, CUTS[-1])
        faults["upstream-conflict"] = {"operation": "retain_genuine_m3_dead_letter_with_unresolved_scope",
                                       "offset": captures["upstream-conflict"]["channels"]["dlq"]["end"] - 1,
                                       "also_contains_writer_conflict": "writer-conflict" in captures}
    return primary, spec, candidates, captures, faults, processes


def materialize(scope, primary, restore, spec, candidates, scenario, cut, *, older_cut=CUTS[0]):
    namespace = scope.namespace(scenario, cut)
    restore.create_namespace(namespace)
    mappings, operations = {}, []
    for role, name in TABLES.items():
        origin_cut = cut
        if scenario in ("partial", "interrupted") and role == "tax":
            origin_cut = older_cut
            operations.append({"operation": "restore_older_table_snapshot", "role": role, "origin_cut": origin_cut})
        pin = candidates[origin_cut].pins[role]
        source = primary.load_table(pin.table)
        snapshot = source.snapshot_by_id(int(pin.snapshot_id))
        version = read_schema(source, snapshot, role)
        schema = source.schemas()[snapshot.schema_id]
        original = source.scan(snapshot_id=snapshot.snapshot_id, selected_fields=tuple(
            field.name for field in schema.columns)).to_arrow()
        require(str(source.metadata.table_uuid) == pin.table_uuid and source.location() == pin.location
                and snapshot.summary.model_dump() == pin.summary, "Primary snapshot changed after inventory capture")
        rows, fault = transform(scenario, role, original)
        if fault:
            operations.append(fault)
        origin = {"pin": asdict(pin), "identity": asdict(spec.identity), "topic_prefix": spec.topic_prefix,
                  "through": origin_cut, "schema": schema_fields(schema), "records": record_fingerprint(original)}
        table = restore.create_table((namespace, name), schema, properties={
            "format-version": "2", "aegis.history.contract-version": str(version),
        })
        route_s3(table, scope.instance.s3)
        table.append(rows, snapshot_properties={
            "aegis.restore.binding": binding(scope.run_id, spec.identity, cut, origin),
        })
        table.refresh()
        route_s3(table, scope.instance.s3)
        restored_pin = make_pin(table, role, spec.identity, cut)
        snapshot = table.current_snapshot()
        objects = snapshot_objects(table, snapshot, scope.warehouse)
        recorded = record_fingerprint(table.scan(snapshot_id=snapshot.snapshot_id).to_arrow())
        restored_schema = schema_fields(table.schemas()[snapshot.schema_id])
        require(restored_schema == origin["schema"], "Recovery schema differs from the pinned origin")
        require(recorded == record_fingerprint(rows), "Logical copy did not match its staged records")
        mappings[role] = {
            "namespace": namespace, "through": cut, "origin": origin, "restore": asdict(restored_pin),
            "restore_schema": restored_schema, "records": recorded,
            "files": file_digests(table, objects), "copy_method": "logical_exact_snapshot_read_and_parquet_append",
            "matches_origin_records": recorded == origin["records"],
        }
    return {"through": cut, "namespace": namespace, "tables": mappings}, operations


def preserve_bundle(scope, store, capture, scenario, candidates, operations, source_head):
    bundle = scope.bundle(scenario)
    evidence = bundle / "evidence"
    evidence.mkdir(parents=True)
    manifests = sorted(store.root.glob("manifest-*.json"))
    datafiles = [read(path)["file"] for path in manifests]
    for name in [*(path.name for path in manifests), *datafiles]:
        copy2(store.root / name, evidence / name)
    require(EvidenceStore(evidence, store.identity).prefix() == store.prefix(),
            "Copied audit manifests differ from validated independent evidence")
    if scenario in ("missing-evidence", "damaged-evidence"):
        names = [path.name for path in manifests] if scenario == "missing-evidence" else datafiles[:1]
        operations.append(scope.evidence_fault(scenario, names))
    save(bundle / "capture.json", capture)
    save(bundle / "input.json", {
        "recovery_run_id": scope.run_id, "scenario": scenario, "source_run": asdict(store.identity),
        "source_head": source_head, "source_head_basis": "validated final M2 export after synthetic writes stopped",
        "capture_sha256": digest(capture), "candidates": candidates,
    })
    save(bundle / "fault-log.json", operations)


def tcp_refused(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=4):
            return False
    except ConnectionRefusedError:
        return True
    except OSError:
        return False


def isolation_evidence(scope, client, keys, primary, namespaces):
    ports = primary["ports"]
    with ThreadPoolExecutor(max_workers=len(ports)) as pool:
        refused = {service: {"port": port, "connection_refused": unreachable}
                   for (service, port), unreachable in zip(ports.items(), pool.map(tcp_refused, ports.values()),
                                                           strict=True)}
    process_ids = sorted(set(primary["flink_pids"]))
    # Windows can assign a stopped Flink JVM's PID to an unrelated process before a recovery-only reopen.
    command = (f"Get-Process -Id {','.join(map(str, process_ids))} -ErrorAction SilentlyContinue "
               "| Where-Object ProcessName -eq 'java' | Select-Object -ExpandProperty Id")
    probe = run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
                capture_output=True, text=True, timeout=15)
    running = [int(pid) for pid in probe.stdout.split()]
    actual = sorted(".".join(namespace) for namespace in client.list_namespaces())
    primary_uri = primary["sample_object"]
    # The recovery credentials are scoped to the recovery bucket; the read must fail.
    recovered_primary = True
    try:
        with object_store(keys, scope.instance).open_input_file(object_key(primary_uri, WAREHOUSE)) as stream:
            stream.read(1)
    except OSError:
        recovered_primary = False
    topology = primary["primary_storage"] != str(scope.child("recovery-warehouse"))
    passed = (all(check["connection_refused"] for check in refused.values()) and not running
              and probe.returncode in (0, 1) and not recovered_primary and topology
              and actual == sorted(namespaces) and primary["separate_storage_credentials"] is True
              and primary["primary_postgres_stopped"] is True)
    return {**primary, "passed": passed, "checked_from_recovery_verifier_pid": os.getpid(),
            "primary_service_probes": refused, "still_running_flink_pids": running,
            "recovery_catalog": scope.instance.rest, "recovery_object_endpoint": scope.instance.s3,
            "recovery_warehouse": scope.warehouse, "recovery_storage": str(scope.child("recovery-warehouse")),
            "recovery_namespaces": actual, "primary_object_readable_using_recovery": recovered_primary}


def assess_bundle(scope, scenario, max_candidates):
    started = monotonic()
    bundle = scope.bundle(scenario)
    inputs = read(bundle / "input.json")
    if (inputs["recovery_run_id"] != scope.run_id or inputs["scenario"] != scenario
            or digest(inputs) != read(scope.child("prepared.json"))["bundle_sha256"][scenario]):
        raise ValueError("Assessment input does not match the sealed recovery inventory")
    recovery_dir = scope.child("recovery-warehouse")
    keys = verification_keys(recovery_dir)
    prepared = read(scope.child("prepared.json"))
    outage = read(scope.child("outage.json"))
    client = None
    try:
        client = catalog(keys, scope.warehouse, scope.instance)
        isolation = isolation_evidence(scope, client, keys, outage, prepared["namespaces"])
    except (Exception, KeyboardInterrupt) as defect:
        isolation = {**outage, "passed": False, "error": str(defect) or type(defect).__name__}
    store = EvidenceStore(scope.child("bundles", scenario, "evidence"), Identity(**inputs["source_run"]))
    capture_error = None
    try:
        capture = read(bundle / "capture.json")
        if digest(capture) != inputs["capture_sha256"]:
            raise ValueError("Closed capture checksum does not match the prepared inventory")
    except (OSError, ValueError) as defect:
        capture_error = str(defect)
        capture = {}
    evaluator = partial(evaluate_restored, client, scope.warehouse, scope.instance.s3, scope.run_id, store, capture)
    value = assess(scope.run_id, scenario, inputs["candidates"], evaluator, store, capture,
                   inputs["source_head"], isolation, max_candidates=max_candidates,
                   elapsed=monotonic() - started)
    value["independent_evidence"]["source_head_basis"] = inputs["source_head_basis"]
    value["independent_evidence"]["capture_error"] = capture_error
    return publish_assessment(bundle, outage, value)


def publish_assessment(bundle, outage, value):
    value["observed_drill_timing"] = {**outage["timing"], "assessment_seconds": value["recovery_seconds"]}
    save(bundle / "assessment.json", value)
    print(f"{value['scenario']} | {value['verdict']} | selected {value['selected_cut']} "
          f"| release {value['release_status']}", flush=True)
    for candidate in value["candidates"]:
        reasons = sorted({finding["code"] for check in candidate["checks"] for finding in check["findings"]})
        print(f"  Cut {candidate['version']} {candidate['verdict']} {' '.join(reasons)}", flush=True)
    print(f"  {value['recommendation']}", flush=True)
    return EXIT[value["verdict"]]


def supervise_assessment(scope, scenario, max_candidates=None):
    bundle = scope.bundle(scenario)
    assessment = bundle / "assessment.json"
    previous = assessment.stat().st_mtime_ns if assessment.exists() else None
    command = [sys.executable, "-u", "-m", "lab.m5_demo", "assess", "--root", str(scope.root),
               "--run-id", scope.run_id, "--scenario", scenario]
    if max_candidates is not None:
        command += ["--max-candidates", str(max_candidates)]
    started = monotonic()
    try:
        result = run(command, timeout=120, check=False)
        if (result.returncode in EXIT.values() and assessment.is_file()
                and assessment.stat().st_mtime_ns != previous):
            return result.returncode
        note = f"Verifier process exited with status {result.returncode} without publishing a new assessment."
    except TimeoutExpired as defect:
        note = f"Verifier process did not publish an assessment within {defect.timeout} seconds."

    inputs = read(bundle / "input.json")
    outage = read(scope.child("outage.json"))
    store = EvidenceStore(bundle / "evidence", Identity(**inputs["source_run"]))
    value = assess(scope.run_id, scenario, inputs["candidates"], None, store, {}, inputs["source_head"],
                   {**outage, "passed": False, "error": note}, elapsed=monotonic() - started)
    value["search_note"] = note
    return publish_assessment(bundle, outage, value)


def demo(scope, lab, scenarios):
    started = monotonic()
    stage_source(lab)
    source_seconds = monotonic() - started
    source_run = read(lab.root / "m4b-cdc-results.json")
    store = EvidenceStore(lab.root / "evidence", Identity(**source_run["identity"]))
    source_head = store.prefix().head
    require(source_head == CUTS[-1], "The source head is not the expected final export")
    primary_dir = scope.child("primary-warehouse")
    recovery_dir = scope.child("recovery-warehouse")
    scope.child("bundles").mkdir()
    with ExitStack() as recovery:
        with lakehouse(primary_dir) as (primary_keys, primary_service):
            with broker(lab):
                primary, spec, originals, captures, faults, processes = write_primary(
                    lab, scope.child("writer"), primary_keys, primary_service, scenarios, store)
            streamed_seconds = monotonic() - started - source_seconds
            copying = monotonic()
            recovery_keys, recovery_service = recovery.enter_context(lakehouse(recovery_dir, scope.instance))
            restored = catalog(recovery_keys, scope.warehouse, scope.instance)
            for cut, original in originals.items():
                save(scope.child(f"primary-cut-{cut}.json"), asdict(original))
            older, _ = materialize(scope, primary, restored, spec, originals, "clean", CUTS[0])
            newest, _ = materialize(scope, primary, restored, spec, originals, "clean", CUTS[1])
            for scenario in scenarios:
                operations = []
                candidate = newest
                if scenario in ("partial", "missing-revision", "duplicate", "conflicting-row", "wrong-invoices",
                                "missing-object", "interrupted", "reference-leak"):
                    candidate, operations = materialize(scope, primary, restored, spec, originals,
                                                        scenario, CUTS[1])
                if scenario == "interrupted":
                    operations.append({"operation": "limit_candidate_search", "max_candidates": 1})
                if scenario == "missing-object":
                    headers = candidate["tables"]["headers"]
                    uri = headers["restore"]["data_files"][0]
                    operations.append(scope.delete_recovery_object(object_store(recovery_keys, scope.instance),
                                                                   scenario, headers, uri))
                if scenario == "reference-leak":
                    headers = candidate["tables"]["headers"]
                    origin = headers["origin"]["pin"]
                    file = next(iter(primary.load_table(origin["table"]).scan(
                        snapshot_id=int(origin["snapshot_id"])).plan_files())).file
                    table = restored.load_table(headers["restore"]["table"])
                    route_s3(table, scope.instance.s3)
                    operations.append(scope.inject_primary_reference(table, headers, file))
                if scenario in faults:
                    operations.append(faults[scenario])
                preserve_bundle(scope, store, captures.get(scenario, captures["clean"]), scenario,
                                [candidate, older], operations, source_head)
            save(scope.child("prepared.json"), {
                "bundle_sha256": {scenario: digest(read(scope.bundle(scenario) / "input.json"))
                                  for scenario in scenarios},
                "namespaces": sorted(".".join(namespace) for namespace in restored.list_namespaces()),
            })
            recovery_sample = resource_sample(recovery_service["pid"])
            copy_seconds = monotonic() - copying
            outage_started = monotonic()
        ports = {name: lab.settings[key] for name, key in
                 (("postgresql", "pg_port"), ("kafka", "broker_port"),
                  ("kafka_controller", "controller_port"), ("kafka_connect", "connect_port"))}
        ports.update({"primary_iceberg_catalog": urlsplit(REST).port, "primary_object_storage": urlsplit(S3).port})
        pids = [p["Id"] for p in source_run["processes"] if p["service"] == "flink"]
        pids.extend(p["pid"] for name, p in processes.items() if "flink" in name)
        save(scope.child("outage.json"), {
            "ports": ports, "flink_pids": pids, "primary_catalog": PRIMARY.rest, "primary_s3": PRIMARY.s3,
            "sample_object": originals[CUTS[-1]].pins["headers"].data_files[0],
            "primary_storage": str(primary_dir), "primary_postgres_stopped": not lab.postgres.running(),
            "primary_seaweedfs_shutdown": primary_service,
            "separate_storage_credentials": primary_keys != recovery_keys,
            "timing": {"source_stage_seconds": source_seconds, "stream_to_primary_seconds": streamed_seconds,
                       "prepare_copies_seconds": copy_seconds, "finish_primary_shutdown_seconds":
                       monotonic() - outage_started},
        })
    with lakehouse(recovery_dir, scope.instance, verification=True):
        for scenario in scenarios:
            supervise_assessment(scope, scenario, 1 if scenario == "interrupted" else None)
    save(scope.child("observed.json"), {
        "source_processes": source_run["processes"], "writer_processes": processes,
        "recovery_seaweedfs": {"pid": recovery_service["pid"], **recovery_sample},
        "recovery_seaweedfs_shutdown": recovery_service,
        "total_seconds": monotonic() - started, "primary_storage_bytes": tree_size(primary_dir / "seaweed"),
        "recovery_storage_bytes": tree_size(recovery_dir / "seaweed"),
        "checkpoint_bytes": tree_size(scope.child("writer", "checkpoints")),
    })
    print(f"Stopped dedicated services. Results in {scope.root}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("demo", "assess", "reopen"))
    add_lab_arguments(parser)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scenario", choices=(*SCENARIOS, "all"), default="clean")
    parser.add_argument("--max-candidates", type=int)
    args = parser.parse_args()
    if args.action == "demo" and args.max_candidates is not None:
        parser.error("--max-candidates is available for assess and reopen")
    if args.action != "demo" and (args.scenario == "all" or
                                  args.max_candidates is not None and args.max_candidates < 0):
        parser.error("assess and reopen require one scenario and a nonnegative candidate limit")
    scope = RecoveryRun(args.root, args.run_id, create=args.action == "demo")
    if args.action == "demo":
        scenarios = SCENARIOS if args.scenario == "all" else (args.scenario,)
        demo(scope, Lab(scope.child("source"), args.tools, args.pg_bin), scenarios)
    elif args.action == "reopen":
        with lakehouse(scope.child("recovery-warehouse"), scope.instance, verification=True):
            status = supervise_assessment(scope, args.scenario, args.max_candidates)
        raise SystemExit(status)
    else:
        raise SystemExit(assess_bundle(scope, args.scenario, args.max_candidates))


if __name__ == "__main__":
    main()
