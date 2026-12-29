"""Exercise a real Flink assembly timeout and revalidate the retained transaction on an isolated broker."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aegis.m2.exporter import export_lock
from aegis.m2.store import json_bytes
from aegis.redrive import verify_resolution
from aegis.recovery import digest
from aegis.replay_plan import retained_revisions
from lab.aegis_cdc import Lab, eventually, free_ports
from lab.m3_stream import Worker
from lab.m3_verify import capture
from lab.m3a_verify import require, tree_size
from lab.m4a_verify import resource_sample
from lab.m4b_stream import read
from lab.m4b_verify import broker, collect, produce
from lab.m5_faults import RecoveryRun
from lab.m6_recovery import Run, immutable


def records(lab, namespace, channel):
    return [{"topic": f"{namespace}.{channel}", "partition": 0, "offset": index,
             "key": key.decode() if key else None, "body": json.loads(value)}
            for index, (key, value) in enumerate(collect(lab, namespace, channel))]


def publish_source_records(lab, rows):
    for row in rows:
        channel = row["topic"].removeprefix(lab.prefix + ".")
        require(row["topic"] in lab.topics, "Unexpected source topic during redrive")
        produce(lab, lab.prefix, channel, [(json_bytes(row["key"]), json_bytes(row["value"]))])


def expect_blocked(store, retained, expired, buffered, missing, redriven, unresolved):
    try:
        verify_resolution(store, retained, expired, buffered, missing, redriven, unresolved)
    except ValueError as defect:
        return str(defect)
    raise RuntimeError("Unsafe DLQ resolution")


def redrive(run, tools, pg_bin):
    started = monotonic()
    with run.session() as operation:
        _, _, _, _, store, capture_closed = operation.plan("partial")
    retained = retained_revisions(capture_closed, store.identity, 2)[2]
    fixture = read(run.source.child("source", "fixture.json"))
    missing, = [row for row in fixture if row["value"].get("source", {}).get("table") == "invoice_line"
                and row["key"]["line"] == 2]
    pending = [row for row in fixture if row != missing]
    timeout_ms = 5000
    root = run.child(f"redrive-{uuid4().hex}")
    root.mkdir()
    immutable(root / "fault-input.json", {"method": "withhold_one_original_line_until_flink_timer_expires",
              "timeout_ms": timeout_ms, "original_input": fixture, "withheld": missing,
              "source_fixture": str(run.source.child("source", "fixture.json")), "fixture_sha256": digest(fixture)})
    lab = Lab(root, tools, pg_bin)
    broker_port, controller_port = free_ports(2)
    lab.settings = {"source_id": store.identity.source_id, "broker_port": broker_port, "controller_port": controller_port}
    immutable(root / "redrive-broker.json", lab.settings)
    lab.initialize_broker()
    with broker(lab):
        resources = {"kafka": resource_sample(lab.broker.pid)}
        quarantine = Worker(lab, drill=True)
        with quarantine.run("quarantine", timeout_ms=timeout_ms):
            resources["quarantine_flink"] = resource_sample(quarantine.process.pid)
            produce(lab, quarantine.namespace, "input", [(None, json_bytes(row)) for row in pending])
            capture(lab, quarantine.namespace, "dlq", 1, quarantine)
            require(not capture(lab, quarantine.namespace, "revisions", worker=quarantine),
                    "The incomplete transaction emitted a revision")
            input_capture = records(lab, quarantine.namespace, "input")
            expired = records(lab, quarantine.namespace, "dlq")
        buffered = [entry["body"] for entry in input_capture]
        require(buffered == pending, "Isolated Kafka input differs from the retained events")
        immutable(root / "quarantine.json", {"input": input_capture, "dead_letters": expired})
        before = expect_blocked(store, retained, expired, buffered, None, [], [])

        worker = Worker(lab)
        with worker.run("redrive"):
            resources["redrive_flink"] = resource_sample(worker.process.pid)
            publish_source_records(lab, [*buffered, missing])
            capture(lab, worker.namespace, "revisions", 1, worker)
            publish_source_records(lab, [*buffered, missing])
            eventually("Flink confirmed every identical event redelivery",
                       lambda: worker.read_log().count(f"DUPLICATE {retained['body']['xid']} ") == len(fixture))
            redriven = records(lab, worker.namespace, "revisions")
            clean_dlq = records(lab, worker.namespace, "dlq")
            isolated_input = []
            for topic in lab.topics:
                actual = records(lab, lab.prefix, topic.removeprefix(lab.prefix + "."))
                expected = [(row["key"], row["value"]) for row in [*buffered, missing] if row["topic"] == topic]
                require([(json.loads(entry["key"]), entry["body"]) for entry in actual] == expected * 2,
                        f"Isolated redrive input differs from the two recorded deliveries on {topic}")
                isolated_input.extend(actual)
            proof = verify_resolution(store, retained, expired, buffered, missing, redriven, clean_dlq,
                                      isolated_input=isolated_input, original_input=fixture)
            immutable(root / "resolution.json", {"resolution": proof, "retained_revision": retained,
                      "redrive_outputs": redriven, "redrive_dead_letters_at_verification": clean_dlq,
                      "isolated_input": isolated_input})

            conflict = deepcopy(missing)
            conflict["value"]["after"]["net"] += 1
            publish_source_records(lab, [conflict])
            capture(lab, worker.namespace, "dlq", 1, worker)
            conflict_dlq = records(lab, worker.namespace, "dlq")
            require(len(conflict_dlq) == 1 and conflict_dlq[0]["body"]["reason"] == "late_or_reused_xid"
                    and conflict_dlq[0]["body"]["record"]["value"] == conflict["value"],
                    "Flink did not quarantine the conflicting stable revision input")
            after = expect_blocked(store, retained, expired, buffered, missing, redriven, conflict_dlq)
            offset = conflict_dlq[0]["body"]["record"]["offset"]
            worker.checkpoint_after(f"INPUT {conflict['topic']} {offset} xid={proof['xid']}")

        require(records(lab, quarantine.namespace, "dlq") == expired, "Original dead letter was changed")
        require(records(lab, worker.namespace, "revisions") == redriven, "Conflicting input added logical output")
        require(records(lab, quarantine.namespace, "input") == input_capture, "Original rejected input was changed")
    summary = {"schema_version": 1, "resolution": proof, "unrepaired_verdict": "HELD", "unrepaired_reason": before,
               "post_conflict_verdict": "HELD", "post_conflict_reason": after, "negative_probe": conflict_dlq,
               "original_dead_letter_unchanged": True, "original_rejected_input_unchanged": True,
               "logical_revision_count_after_redelivery_and_conflict": len(redriven), "processes": resources,
               "kafka_bytes": tree_size(root / "kafka-data"), "checkpoint_bytes": tree_size(root / "checkpoints"),
               "seconds": monotonic() - started}
    immutable(root / "redrive-report.json", summary)
    return root, summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--m5-root", required=True)
    parser.add_argument("--m5-run-id", required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--tools", type=Path, default=Path(".venv/cdc-tools"))
    parser.add_argument("--pg-bin", type=Path, default=Path(".venv/pg-tools/pgsql/bin"))
    args = parser.parse_args()
    run = Run(RecoveryRun(args.m5_root, args.m5_run_id), args.workspace)
    with export_lock(run.child(".redrive.lock")):
        root, result = redrive(run, args.tools, args.pg_bin)
    print(json_bytes({"artifacts": str(root), **result}).decode(), end="")


if __name__ == "__main__":
    main()
