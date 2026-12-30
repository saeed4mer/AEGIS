"""Run the native M3–M6 pipeline against a sealed UI3 dataset."""

from dataclasses import asdict
from functools import partial
from time import monotonic
from urllib.parse import urlsplit
from uuid import uuid4

from aegis.history import TABLES, inventory_candidate, latest_invoice_rows
from aegis.history_coverage import CHANNELS, examine
from aegis.m2.exporter import export, export_lock
from aegis.m2.source import Source
from aegis.m2.store import EvidenceStore, Identity, arrow_tables
from aegis.m3 import reconcile
from aegis.recovery import digest
from aegis.validation import validate_records
from lab.aegis_cdc import Lab, eventually
from lab.m3_stream import Worker
from lab.m3_verify import capture, write_committed
from lab.m3a_verify import Invoice, require, slot_state
from lab.m4a_services import PRIMARY, REPO, WAREHOUSE, catalog, lakehouse
from lab.m4b_stream import HistoryWorker, await_input, capture_closed, ensure_tables, ensure_topics, read, save
from lab.m4b_verify import await_cut, broker, encoded, make_spec, produce
from lab.m5_demo import materialize, preserve_bundle, supervise_assessment
from lab.m5_faults import RecoveryRun
from lab.m6_recovery import Run, immutable

SCENARIOS = ("partial", "missing-evidence")


def intake_store(directory, receipt):
    path = directory / "evidence"
    if directory.resolve() != directory or path.resolve() != path:
        raise ValueError("Expected the original local intake evidence directory")
    for file in path.iterdir():
        if file.resolve() != file:
            raise ValueError("Intake evidence cannot traverse filesystem links")
    store = EvidenceStore(path, Identity(receipt["sourceId"], receipt["runId"]))
    sealed = store.prefix()
    if (sealed.head != receipt["checkpoint"] or sealed.head != receipt["invoices"]
            or len({row["invoice_id"] for row in sealed.records}) != sealed.head
            or sum(len(row["line_nets"]) for row in sealed.records) != receipt["lines"]):
        raise ValueError("The sealed records do not match the intake receipt")
    return store, sealed


def stage_source(lab, sealed):
    lab.initialize()
    with lab.running():
        source = lab.postgres.source()
        identity = source.create_run(uuid4())
        store = EvidenceStore(lab.root / "evidence", identity)
        invoices = [Invoice(row["invoice_id"], row["request_id"], row["revision_id"], tuple(row["line_nets"]))
                    for row in sealed.records]
        require(source.write(*invoices[0].args(identity)) == (1, True), "Could not seed the CDC source snapshot")
        lab.start_worker()
        eventually("active logical slot", lambda: slot_state(lab)["active"])
        worker = Worker(lab)
        with worker.run("ui4"):
            baseline_count = len(invoices[0].line_nets) + 2
            baseline = capture(lab, lab.prefix, "baseline", baseline_count, worker)
            require(len(baseline) == baseline_count, "Unexpected CDC snapshot membership")
            xids = {sequence: write_committed(source, identity, invoice, sequence)
                    for sequence, invoice in enumerate(invoices[1:], 2)}
            revisions = capture(lab, lab.prefix, "revisions", sealed.head - 1, worker)
            require([item["seq"] for item in revisions] == list(xids)
                    and all(item["xid"] == xids[item["seq"]] for item in revisions),
                    "Flink revisions do not match the committed transaction identities")
            auditor = Source.from_credentials(lab.postgres.root / "access" / "auditor" / "credentials.json")
            require(export(auditor, store) == sealed.head, "Independent audit export did not reach the source head")
            native = store.prefix(through=sealed.head)
            keys = ("seq", "invoice_id", "request_id", "revision_id", "gross", "tax", "line_nets")
            require(all(all(original[key] == exported[key] for key in keys)
                        for original, exported in zip(sealed.records, native.records, strict=True)),
                    "The new audit export does not match the sealed intake dataset")
            proof = reconcile(store, baseline, revisions, baseline_cut=1, through=sealed.head)
            require(not proof["issues"] and not capture(lab, lab.prefix, "dlq"),
                    "CDC input does not reconcile with the independent source export")
            worker.checkpoint_after(f"xid={xids[sealed.head]}")
            pid = worker.process.pid
    return store, baseline, revisions, pid


def write_primary(lab, scope, keys, store, baseline, revisions, cuts):
    prefix = lab.prefix + ".ui4"
    ensure_topics(lab, prefix, CHANNELS)
    client = catalog(keys, WAREHOUSE)
    namespace = "invoice_history"
    ensure_tables(client, namespace)
    writer_root = scope.child("writer")
    spec = make_spec(lab, writer_root, store.identity, namespace, prefix, len(baseline))
    worker = HistoryWorker(lab, writer_root, keys, spec)
    inventory = {}
    with worker.run("ui4"):
        produce(lab, prefix, "baseline", [encoded(item) for item in baseline])
        previous = 0
        for cut in cuts:
            produce(lab, prefix, "revisions", [encoded(item) for item in revisions[previous:cut - 1]])
            pins = await_cut(client, spec, cut, worker=worker)
            inventory[cut] = inventory_candidate(client, namespace, store.identity, cut, pins)
            previous = cut - 1
        await_input(lab, worker, baseline=len(baseline), revisions=len(revisions))
        pid = worker.process.pid
    closed = capture_closed(lab, spec, cuts[-1])
    require(not any(examine(closed, store, cuts[-1])), "The closed Kafka capture lacks independent coverage")
    return client, spec, inventory, closed, pid


def read_candidate(client, candidate):
    history = {}
    for role, entry in candidate["tables"].items():
        pin = entry["restore"]
        table = client.load_table(pin["table"])
        require(str(table.metadata.table_uuid) == pin["table_uuid"], "Restored snapshot identity changed")
        history[role] = table.scan(snapshot_id=int(pin["snapshot_id"])).to_arrow().to_pylist()
    return latest_invoice_rows(history)


def prepare_restore(scope, lab, store, baseline, revisions, source_pid, head, scenario, progress):
    started = monotonic()
    primary_path = scope.child("primary-warehouse")
    restored_path = scope.child("recovery-warehouse")
    cuts = (head - 1, head)
    progress("history")
    with lakehouse(primary_path) as (keys, primary_service):
        with broker(lab):
            primary, spec, inventory, closed, writer_pid = write_primary(
                lab, scope, keys, store, baseline, revisions, cuts
            )
        progress("fault")
        with lakehouse(restored_path, scope.instance) as (restore_keys, _):
            restored = catalog(restore_keys, scope.warehouse, scope.instance)
            copy = partial(materialize, scope, primary, restored, spec, inventory, older_cut=cuts[0])
            older, _ = copy("clean", cuts[0])
            latest, faults = copy("partial" if scenario == "partial" else "clean", head)
            staged = read_candidate(restored, latest)
            preserve_bundle(scope, store, closed, scenario, [latest, older], faults, head)
            save(scope.child("prepared.json"), {
                "bundle_sha256": {scenario: digest(read(scope.bundle(scenario) / "input.json"))},
                "namespaces": sorted(".".join(name) for name in restored.list_namespaces()),
            })
    ports = {name: lab.settings[key] for name, key in (
        ("postgresql", "pg_port"), ("kafka", "broker_port"), ("kafka_controller", "controller_port"),
        ("kafka_connect", "connect_port"),
    )}
    ports.update(primary_iceberg_catalog=urlsplit(PRIMARY.rest).port, primary_object_storage=urlsplit(PRIMARY.s3).port)
    save(scope.child("outage.json"), {
        "ports": ports, "flink_pids": [source_pid, writer_pid], "primary_catalog": PRIMARY.rest,
        "primary_s3": PRIMARY.s3, "sample_object": inventory[head].pins["headers"].data_files[0],
        "primary_storage": str(primary_path), "primary_postgres_stopped": not lab.postgres.running(),
        "primary_seaweedfs_shutdown": primary_service, "separate_storage_credentials": keys != restore_keys,
        "timing": {"history_and_restore_seconds": monotonic() - started},
    })
    return staged


def local_checks(rows):
    gross, net, tax = (sum(row[field] for row in rows[role]) for role, field in
                       (("headers", "gross"), ("lines", "net"), ("tax", "tax")))
    aggregate = (bool(rows["headers"]) and len(rows["headers"]) == len(rows["tax"])
                 and gross == net + tax and net == 20 * tax)
    _, checks = validate_records(arrow_tables(rows))
    return {"aggregate": "PASS" if aggregate else "FAIL",
            "internal": "PASS" if all(check.status == "PASS" for check in checks) else "FAIL"}


def amounts(rows):
    if rows is None:
        return {}
    result = {row["id"]: {"grossFils": str(row["gross"]), "taxFils": None, "lineNetsFils": []}
              for row in rows["headers"]}
    for row in rows["tax"]:
        result[row["id"]]["taxFils"] = str(row["tax"])
    for row in rows["lines"]:
        result[row["id"]]["lineNetsFils"].append(str(row["net"]))
    return result


def comparison(assessment, original, restored, repaired):
    affected = {invoice for finding in assessment["affected_transactions_and_invoices"]
                for invoice in finding["invoice_ids"]}
    versions = [amounts(rows) for rows in (original, restored, repaired)]
    return [{"invoiceId": str(invoice), **dict(zip(
        ("original", "restored", "repaired"), (rows.get(invoice) for rows in versions), strict=True
    ))} for invoice in sorted(affected)]


def execute_replay(scope, experiment):
    run = Run(scope, REPO / "runs" / f"m6-ui4-{experiment}")
    with run.session(writer=True) as operation:
        plan, anchor, *_ = operation.plan("partial")
        immutable(run.child(f"plan-{plan['plan_id']}.json"), plan)
        if plan["status"] != "EXECUTABLE":
            return plan, None
        loaded = operation.load(plan["plan_id"])
        operation.record(plan, "starting", anchor)
        return plan, operation.execute(loaded)


def run_recovery(experiment, scenario, intake_path, receipt, pg_bin, progress):
    if scenario not in SCENARIOS:
        raise ValueError("Unsupported recovery scenario")
    started = monotonic()
    with export_lock(REPO / "runs" / ".ui4-native.lock"):
        source_store, sealed = intake_store(intake_path, receipt)
        require(sealed.head >= 2, "A native recovery experiment requires at least two invoices")
        scope = RecoveryRun(REPO / "runs" / f"m5-ui4-{experiment}", experiment, create=True)
        lab = Lab(scope.child("source"), REPO / ".venv" / "cdc-tools", pg_bin)
        progress("capture")
        store, baseline, revisions, pid = stage_source(lab, sealed)
        restored = prepare_restore(scope, lab, store, baseline, revisions, pid, sealed.head, scenario, progress)
        progress("assess")
        with lakehouse(scope.child("recovery-warehouse"), scope.instance, verification=True):
            supervise_assessment(scope, scenario)
        assessment = read(scope.bundle(scenario) / "assessment.json")
        plan, replay = None, None
        if scenario == "partial" and assessment["verdict"] == "VERIFIED":
            observed = assessment["observed_mix"]
            require(assessment["selected_cut"] == sealed.head - 1 and observed["verdict"] == "INVALID"
                    and any(item["table"] == "tax" and sealed.head in item["sequences"]
                            for item in assessment["known_missing_committed_transactions"]),
                    "The native assessment did not observe the intended older tax snapshot")
            progress("replay")
            plan, replay = execute_replay(scope, experiment)

    verified = replay is not None and replay["verdict"] == "VERIFIED"
    original = {role: table.to_pylist() for role, table in source_store.expected(sealed.head).records.items()}
    findings = [{"table": item["table"], "code": item["finding"], "cut": item["cut"],
                 "revisions": item["sequences"], "invoiceIds": [str(i) for i in item["invoice_ids"]]}
                for item in assessment["affected_transactions_and_invoices"]]
    report = {
        "runId": experiment, "sourceRunId": receipt["runId"], "nativeSourceRun": asdict(store.identity),
        "state": "verified" if verified else "refused", "scenario": scenario, "sourceCut": sealed.head,
        "selectedCut": assessment["selected_cut"], "verifiedCut": replay["selected_cut"] if verified else None,
        "assessmentVerdict": assessment["verdict"], "releaseStatus": assessment["release_status"],
        "checks": {**local_checks(restored), "independent": assessment["observed_mix"]["verdict"]
                   if assessment["observed_mix"] else "UNVERIFIABLE"},
        "candidates": [{"cut": item["version"], "verdict": item["verdict"],
                        "findings": sorted({finding["code"] for check in item["checks"] for finding in check["findings"]})}
                       for item in assessment["candidates"]],
        "findings": findings,
        "replayedRevisions": [item["seq"] for item in plan["transactions"]] if verified else [],
        "records": comparison(assessment, original, restored, replay["latest_invoice_projection"] if verified else None),
        "tableCommits": replay.get("table_commits") if replay else None,
        "elapsedSeconds": round(monotonic() - started, 2),
        "assessmentPath": f"runs/{scope.root.name}/bundles/{scenario}/assessment.json",
        "proofPath": f"runs/m6-ui4-{experiment}/report-{replay['report_id']}.json" if replay else None,
        "planId": plan["plan_id"] if plan else None,
        "approvalEligible": verified,
    }
    if not verified:
        reason = assessment["independent_evidence"].get("validation_error")
        if scenario == "missing-evidence" and not assessment["independent_evidence"]["validated_through"]:
            reason = "The restored copy has no independent audit evidence. AEGIS could establish no recovery point."
        elif plan and plan["status"] == "REFUSED":
            reason = "The audited planner refused replay because retained inputs were insufficient or conflicted."
        elif replay:
            reason = "Replay did not produce an independently verified target."
        report["message"] = reason or assessment["recommendation"]
    return report
