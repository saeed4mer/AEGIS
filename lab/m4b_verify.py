"""Real M4B staged integration of the M3 Kafka output, Iceberg and offline M2 evidence."""

import argparse
from contextlib import closing, contextmanager
from dataclasses import asdict
import json
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, Producer

from aegis.history import TABLES, inventory_candidate, latest_invoice_rows, verify
from aegis.history_coverage import CHANNELS
from aegis.lakehouse_schema import HISTORY_NAMESPACE
from aegis.m2.store import EvidenceStore, Identity
from lab.aegis_cdc import Lab, eventually
from lab.m3_stream import Worker
from lab.m3_verify import continuous
from lab.m3a_verify import require, tree_size
from lab.m4a_services import WAREHOUSE, catalog, lakehouse
from lab.m4a_verify import resource_sample
from lab.m4b_fault import held_tax_commit
from lab.m4b_maintenance import maintenance
from lab.m4b_stream import (
    HistoryWorker, JobSpec, await_input, capture_closed, ensure_tables, ensure_topics, kafka_config,
    partition_window, raw_records, read, save,
)


def produce(lab, prefix, channel, records):
    producer = Producer({**lab.client_config, "acks": "all", "message.timeout.ms": 15000})
    failures = []
    for key, value in records:
        producer.produce(f"{prefix}.{channel}", key=key, value=value, partition=0,
                         on_delivery=lambda error, msg: failures.append(str(error)) if error else None)
    require(producer.flush(20) == 0 and not failures, f"Kafka delivery failed: {failures}")


def encoded(body):
    return body["id"].encode(), json.dumps(body).encode()


def collect(lab, prefix, channel):
    topic = f"{prefix}.{channel}"
    with closing(Consumer(kafka_config(lab, prefix + ".integration-read"))) as consumer:
        return raw_records(consumer, topic, partition_window(consumer, topic))


def stage_source(lab):
    lab.initialize()
    with lab.running():
        _, fixture, summary = continuous(lab)
        save(lab.root / "fixture.json", fixture)
        save(lab.root / "m4b-cdc-results.json", summary)


def make_spec(lab, root, identity, namespace, prefix, baseline_end, **options):
    return JobSpec(identity.source_id, identity.run_id, prefix, namespace, prefix + ".history", 1, baseline_end,
                   lab.client_config["bootstrap.servers"], str(root.resolve() / "checkpoints"), **options)


def await_cut(client, spec, through, *, worker=None, roles=tuple(TABLES)):
    def complete():
        if worker:
            worker.read_log()
        snapshots = {}
        for role in roles:
            table = client.load_table((spec.namespace, TABLES[role]))
            snapshot = table.current_snapshot()
            if snapshot is None:
                return None
            sequences = set(table.scan(snapshot_id=snapshot.snapshot_id, selected_fields=("seq",)).to_arrow()["seq"].to_pylist())
            if sequences != set(range(1, through + 1)):
                return None
            snapshots[role] = snapshot.snapshot_id
        return snapshots

    return eventually(f"Iceberg snapshot coverage through {through} on {roles}", complete, timeout=90)


def findings(report):
    return {finding["code"] for candidate in report["candidates"] for check in candidate["checks"]
            for finding in check["findings"]}


def report(root, name, client, spec, store, capture, candidates):
    value = verify(client, spec.warehouse, spec.namespace, store, capture, candidates, catalog_uri=spec.catalog)
    save(root / f"{name}.json", value)
    print(f"{name}: {value['verdict']} selected {value['selected']['version'] if value['selected'] else None}", flush=True)
    return value


def sample(lab, service, worker):
    return {"kafka": resource_sample(lab.broker.pid), "seaweedfs": resource_sample(service["pid"]),
            "flink": resource_sample(worker.process.pid)}


def staged(lab, root, keys, service, client, store, baseline, revisions):
    prefix = lab.prefix + ".m4b_" + uuid4().hex[:8]
    ensure_topics(lab, prefix, CHANNELS)
    ensure_tables(client, HISTORY_NAMESPACE)
    spec = make_spec(lab, root / "writer", store.identity, HISTORY_NAMESPACE, prefix, len(baseline))
    worker = HistoryWorker(lab, root / "writer", keys, spec)
    first = {
        "direct_kafka_topics": [f"{lab.prefix}.baseline", f"{lab.prefix}.revisions"],
        "replayed_baseline_records": len(baseline), "replayed_live_records": len(revisions),
    }
    with worker.run("before-interruption"):
        produce(lab, prefix, "revisions", revisions[:1])
        produce(lab, prefix, "baseline", baseline[:-1])
        worker.wait_log(f"INPUT {prefix}.revisions 0 seq=2")
        checkpoint = worker.checkpoint_after(f"INPUT {prefix}.baseline {len(baseline) - 2} seq=1")
        first["pending_checkpoint"] = str(checkpoint)
        first["pending_group_offsets"] = await_input(lab, worker, baseline=len(baseline) - 1, revisions=1)
        require(all(client.load_table((HISTORY_NAMESPACE, name)).current_snapshot() is None for name in TABLES.values()),
                "Unsealed baseline emitted data")
        first["interrupted_pid"] = worker.process.pid
        worker.interrupt()
    print("Interrupted the writer with a checkpointed partial baseline and buffered live revision.", flush=True)

    with worker.run("restored", restore=checkpoint):
        worker.wait_log("RESTORED true")
        first["restored_pid"] = worker.process.pid
        produce(lab, prefix, "baseline", baseline[-1:])
        worker.wait_log("EMIT 2")
        first["first_committed_checkpoint"] = str(worker.checkpoint_after("EMIT 2"))
        old_ids = await_cut(client, spec, 2, worker=worker)
        older = inventory_candidate(client, spec.namespace, store.identity, 2, old_ids)

        produce(lab, prefix, "baseline", baseline[:1])
        produce(lab, prefix, "revisions", revisions[:1])
        worker.wait_log("DUPLICATE live 2")
        worker.wait_log("DUPLICATE baseline 1")
        first["redelivery_group_offsets"] = await_input(lab, worker, baseline=len(baseline) + 1, revisions=2)
        require(await_cut(client, spec, 2, worker=worker) == old_ids, "An exact redelivery committed more rows")

        produce(lab, prefix, "revisions", list(reversed(revisions[1:])))
        worker.wait_log("EMIT 4")
        log = worker.read_log()
        require(log.index("EMIT 3\n") < log.index("EMIT 4\n"), "Live revisions escaped source order")
        new_ids = await_cut(client, spec, 4, worker=worker)
        newest = inventory_candidate(client, spec.namespace, store.identity, 4, new_ids)
        first["group_offsets_through_4"] = await_input(lab, worker, baseline=len(baseline) + 1, revisions=4)
        last = worker.checkpoint_after("EMIT 4")
        first["processes"] = sample(lab, service, worker)
    clean_capture = capture_closed(lab, spec, 4)
    save(root / "capture-clean.json", clean_capture)
    save(root / "candidate-2.json", asdict(older))
    save(root / "candidate-4.json", asdict(newest))
    clean = report(root, "complete-history", client, spec, store, clean_capture, [newest, older])
    require(clean["selected"] and clean["selected"]["version"] == 4, "Current history did not verify")

    # Reopen from a checkpoint after all intended appends and offer conflicting messages with the same stable keys.
    conflict = json.loads(revisions[1][1])
    conflict["line_nets"][0] += 20
    conflict["gross"] += 21
    conflict["tax"] += 1
    unsupported = json.loads(revisions[2][1])
    unsupported["gross"] = 19.5
    with worker.run("conflicts", restore=last):
        worker.wait_log("RESTORED true")
        produce(lab, prefix, "revisions", [encoded(conflict), encoded(unsupported)])
        worker.wait_log("QUARANTINE revision_conflict 3")
        worker.wait_log("QUARANTINE invalid_integer 4")
        await_input(lab, worker, baseline=len(baseline) + 1, revisions=6)
        require(await_cut(client, spec, 4, worker=worker) == new_ids, "A conflict produced physical changes")
    bad_capture = capture_closed(lab, spec, 4)
    save(root / "capture-conflicts.json", bad_capture)
    blocked = report(root, "writer-conflicts", client, spec, store, bad_capture, [newest, older])
    require(blocked["selected"] and blocked["selected"]["version"] == 2 and "unresolved_conflict" in findings(blocked),
            "Expected the known conflicts to block only the affected prefix")
    first["post_emission_restore_checkpoint"] = str(last)
    return spec, newest, older, clean_capture, first


def copied_history(client, root, spec, source_candidate, store, capture):
    import pyarrow as pa
    import pyarrow.compute as pc

    originals = {role: client.load_table(pin.table).scan(snapshot_id=int(pin.snapshot_id)).to_arrow()
                 for role, pin in source_candidate.pins.items()}
    for namespace, code in (("m4_missing_history", "missing_history_row"), ("m4_duplicate_history", "duplicate_physical_row")):
        ensure_tables(client, namespace)
        written = {}
        for role, rows in originals.items():
            if code == "missing_history_row":
                rows = rows.filter(pc.not_equal(rows["seq"], 2))
            elif role == "headers":
                rows = pa.concat_tables([rows, rows.filter(pc.equal(rows["seq"], 2))])
            table = client.load_table((namespace, TABLES[role]))
            table.append(rows, snapshot_properties={"aegis.drill": code})
            written[role] = rows.to_pylist()
        if code == "missing_history_row":
            require(latest_invoice_rows(written) == latest_invoice_rows({role: rows.to_pylist()
                                                                       for role, rows in originals.items()}),
                    "The omission drill changed the latest invoice state")
        pinned = inventory_candidate(client, namespace, store.identity, 4)
        value = verify(client, spec.warehouse, namespace, store, capture, [pinned], catalog_uri=spec.catalog)
        save(root / f"{namespace}.json", value)
        require(value["verdict"] == "INVALID" and code in findings(value) and value["latest_invoice_projection"] is None,
                f"History verifier failed closed incorrectly for {code}")


def partial_commit(lab, root, keys, client, store, baseline, revisions):
    namespace = "m4_partial_commit"
    prefix = lab.prefix + ".m4b_partial_" + uuid4().hex[:8]
    ensure_topics(lab, prefix, CHANNELS)
    ensure_tables(client, namespace)
    state = root / "partial-writer"
    with held_tax_commit(namespace) as (endpoint, armed, requested, release):
        spec = make_spec(lab, state, store.identity, namespace, prefix, len(baseline), catalog=endpoint)
        worker = HistoryWorker(lab, state, keys, spec)
        with worker.run("partial"):
            produce(lab, prefix, "baseline", baseline)
            produce(lab, prefix, "revisions", revisions[:1])
            old = await_cut(client, spec, 2, worker=worker)
            older = inventory_candidate(client, namespace, store.identity, 2, old)
            armed.set()
            produce(lab, prefix, "revisions", revisions[1:])
            worker.wait_log("EMIT 4")
            require(requested.wait(40), "The tax commit never reached the fault gate")
            advanced = await_cut(client, spec, 4, worker=worker, roles=("headers", "lines"))
            checkpoint = worker.checkpoint_after("EMIT 4")
            offsets = await_input(lab, worker, baseline=len(baseline), revisions=len(revisions))
            tax = client.load_table((namespace, TABLES["tax"])).current_snapshot().snapshot_id
            require(tax == old["tax"], "Tax advanced while its commits were held")
            worker.interrupt()
            release.set()
    newest = inventory_candidate(client, namespace, store.identity, 4, {**advanced, "tax": tax})
    capture = capture_closed(lab, spec, 4)
    save(root / "capture-partial-commit.json", capture)
    value = report(root, "partial-cross-table-commit", client, spec, store, capture, [newest, older])
    require(value["selected"] and value["selected"]["version"] == 2 and "missing_history_row" in findings(value),
            "The incomplete physical commit was not rejected with an independently verified fallback")
    save(root / "partial-commit-observed.json", {"checkpoint": str(checkpoint), "group_offsets": offsets,
         "held_table": TABLES["tax"], "old": asdict(older), "incomplete": asdict(newest)})
    return spec, newest, older


def source_conflicts(lab, baseline):
    worker = Worker(lab, drill=True)
    existing = collect(lab, worker.namespace, "dlq")
    if existing:
        require(len(existing) == 2, "Unexpected contents in the source conflict topics")
        return existing
    header = next(json.loads(raw)["record"] for _, raw in baseline
                  if json.loads(raw)["record"]["value"]["source"]["table"] == "invoice_header")
    with worker.run("m4b-source-conflicts"):
        produce(lab, worker.namespace, "input", [(None, json.dumps(header).encode())])
        eventually("genuine M3 snapshot output", lambda: collect(lab, worker.namespace, "baseline"))
        header["value"]["after"]["gross"] += 1
        produce(lab, worker.namespace, "input", [(None, json.dumps(header).encode()), (None, b'{"value":{}}')])
        def captured():
            items = collect(lab, worker.namespace, "dlq")
            return items if len(items) == 2 else None
        dead = eventually("genuine M3 DLQ entries", captured)
    return dead


@contextmanager
def broker(lab):
    lab.start_broker()
    try:
        yield
    finally:
        lab.stop_broker()


def run(root, lab):
    root.mkdir(parents=True)
    source_run = read(lab.root / "m4b-cdc-results.json")
    store = EvidenceStore(lab.root / "evidence", Identity(**source_run["identity"]))
    with broker(lab):
        baseline = collect(lab, lab.prefix, "baseline")
        revisions = collect(lab, lab.prefix, "revisions")
        require(len(baseline) == 4 and len(revisions) == 3 and not collect(lab, lab.prefix, "dlq"),
                "Expected the sealed four-revision M3 source run")
        upstream = source_conflicts(lab, baseline)
        with lakehouse(root / "warehouse") as (keys, service):
            client = catalog(keys, WAREHOUSE)
            spec, newest, older, capture, evidence = staged(lab, root, keys, service, client, store, baseline, revisions)
            copied_history(client, root, spec, newest, store, capture)
            known, uncertain = upstream
            produce(lab, spec.topic_prefix, "dlq", [known])
            closed = capture_closed(lab, spec, 4)
            save(root / "capture-m3-known.json", closed)
            value = report(root, "m3-conflict-known", client, spec, store, closed, [newest, older])
            require(value["selected"] is None and "unresolved_conflict" in findings(value),
                    "Scoped M3 dead-letter conflict escaped")
            partial_spec, partial_latest, partial_older = partial_commit(lab, root, keys, client, store, baseline, revisions)
            produce(lab, partial_spec.topic_prefix, "dlq", [uncertain])
            closed = capture_closed(lab, partial_spec, 4)
            save(root / "capture-m3-uncertain.json", closed)
            value = report(root, "m3-conflict-uncertain", client, partial_spec, store, closed, [partial_latest, partial_older])
            require(value["selected"] is None and "unresolved_conflict_uncertain_scope" in findings(value),
                    "M3 dead letter with uncertain scope escaped")
            maintenance(root, keys, client, spec, older, newest, capture, store)
            save(root / "staged-summary.json", {**evidence, "source_stage_processes": source_run["processes"],
                                               "checkpoint_bytes": tree_size(root / "writer" / "checkpoints")})
    print(f"M4B staged integration results in {root}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--source-root", required=True, type=Path)
    parser.add_argument("--tools", type=Path, default=Path(".venv/cdc-tools"))
    parser.add_argument("--pg-bin", type=Path, default=Path(".venv/pg-tools/pgsql/bin"))
    parser.add_argument("--stage-source", action="store_true")
    args = parser.parse_args()
    lab = Lab(args.source_root, args.tools, args.pg_bin)
    if args.stage_source:
        stage_source(lab)
    run(args.root.resolve(), lab)


if __name__ == "__main__":
    main()
