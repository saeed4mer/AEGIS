"""M3 continuous integration and isolated Kafka fault/recovery drill."""

import argparse
from contextlib import closing
from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path
from subprocess import run
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition

from aegis.m2.exporter import export
from aegis.m2.source import Source, write_invoice
from aegis.m2.store import EvidenceStore
from aegis.m3 import reconcile
from lab.aegis_cdc import Lab, add_lab_arguments, eventually
from lab.m3_stream import Worker
from lab.m3a_verify import (
    Invoice, check_revision, consume_cdc, require, resources, slot_state, tree_size,
)


def capture(lab, namespace, channel, minimum=0, worker=None):
    topic = f"{namespace}.{channel}"
    config = {**lab.client_config, "group.id": "m3-inspect", "enable.auto.commit": False}
    with closing(Consumer(config)) as consumer:
        partition = TopicPartition(topic, 0, 0)
        consumer.assign([partition])
        results = []
        deadline = monotonic() + 90
        while monotonic() < deadline:
            if worker:
                worker.read_log()
            if len(results) >= minimum:
                low, high = consumer.get_watermark_offsets(partition, timeout=10)
                require(low == 0, f"Records expired from {topic}")
                if len(results) == high:
                    return results
            message = consumer.poll(0.5)
            if message is None:
                continue
            require(not message.error(), str(message.error()))
            body = json.loads(message.value())
            require(message.key().decode() == body["id"] and body["channel"] == channel,
                    "Incorrect Kafka output key or channel")
            results.append(body)
        raise TimeoutError(f"{topic} received {len(results)} records, expected at least {minimum}")


def write_committed(source, identity, invoice, seq):
    with closing(source.connect("writer")) as conn, conn, conn.cursor() as cursor:
        require(write_invoice(cursor, *invoice.args(identity)) == (seq, True), "Unexpected writer result")
        cursor.execute("SELECT pg_current_xact_id()::text")
        return int(cursor.fetchone()[0]) % (2**32)


def continuous(lab):
    source = lab.postgres.source()
    identity = source.create_run(uuid4())
    auditor = Source.from_credentials(lab.postgres.root / "access" / "auditor" / "credentials.json")
    store = EvidenceStore(lab.root / "evidence", identity)
    invoices = [Invoice.sample(n) for n in (101, 202, 303)]
    invoices.append(Invoice(202, str(uuid4()), str(uuid4()), (40, 60, 80)))
    offsets = dict.fromkeys(lab.topics, 0)
    require(source.write(*invoices[0].args(identity)) == (1, True), "Could not seed snapshot")
    lab.start_worker()
    eventually("active logical slot", lambda: slot_state(lab)["active"])
    initial = consume_cdc(lab, offsets, 4)
    check_revision(lab, initial, identity, invoices[0], 1, snapshot=True)

    worker = Worker(lab)
    xids = {}
    with worker.run("continuous"):
        baseline = capture(lab, lab.prefix, "baseline", 4, worker)
        require(len(baseline) == 4, "Unexpected snapshot size")
        print("Flink consumed four baseline rows. Writing while all services are active.", flush=True)
        for seq, invoice in enumerate(invoices[1:], 2):
            xids[seq] = write_committed(source, identity, invoice, seq)
            rows = consume_cdc(lab, offsets, len(invoice.line_nets) + 4)
            observed = check_revision(lab, rows, identity, invoice, seq)
            require(observed["xid"] == xids[seq], "Writer and Debezium XID disagree")
            if seq == 2:
                fixture = rows
            streamed = capture(lab, lab.prefix, "revisions", seq - 1, worker)
            require(len(streamed) == seq - 1 and streamed[-1]["seq"] == seq and
                    streamed[-1]["xid"] == xids[seq] and
                    streamed[-1]["commit_lsn"] == observed["commit_lsn"], "Live identity mismatch")
        require(export(auditor, store) == 4, "Independent export failed")
        checkpoint = worker.checkpoint_after(f"xid={xids[4]} stored=7")
        require(not capture(lab, lab.prefix, "dlq"), "Live stream produced DLQ records")
        sample = resources(lab)
        command = (f"Get-Process -Id {worker.process.pid} | Select-Object Id,WorkingSet64,"
                   "PrivateMemorySize64,CPU | ConvertTo-Json -Compress")
        flink = run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
                    capture_output=True, text=True, check=True, timeout=20)
        sample.append({"service": "flink", **json.loads(flink.stdout)})
    lab.stop_worker()
    lab.postgres.stop()
    print("Continuous stream verified. PostgreSQL and Connect stopped.", flush=True)
    return store, fixture, {"identity": asdict(identity), "writer_xids": xids,
                            "live_checkpoint": str(checkpoint), "processes": sample}


def compare(store, baseline, revisions):
    def check(rows):
        return reconcile(store, baseline, rows, baseline_cut=1, through=4)

    actual = check(revisions)
    require(actual["matched"] == {"baseline": [1], "live": [2, 3, 4]} and not actual["issues"],
            f"Mismatch against M2 evidence: {actual}")
    changed = deepcopy(revisions)
    changed[0]["gross"] += 1
    wrong_id = deepcopy(revisions)
    wrong_id[0]["revision_id"] = str(uuid4())
    duplicate = check(revisions + revisions[:1])
    require(not duplicate["issues"] and duplicate["exact_duplicates"] == 1, "Redelivery classification failed")
    faults = {"omission": check(revisions[1:]), "amount": check(changed), "revision_id": check(wrong_id),
              "conflict": check(revisions + changed[:1])}
    require(all(item["issues"] for item in faults.values()), "Controlled evidence discrepancy escaped")
    return {"actual": actual, "controlled_comparisons": faults}


def injected(fixture, xid, seq, time_delta=0):
    """Derive a controlled transaction from one captured two-line invoice."""
    records = deepcopy(fixture)
    for record in records:
        value = record["value"]
        if "status" in value:
            lsn = value["id"].split(":")[1]
            value["id"] = record["key"]["id"] = f"{xid}:{lsn}"
            value["ts_ms"] += time_delta
        else:
            source = value["source"]
            source["txId"] = xid
            source["ts_ms"] += time_delta
            value["transaction"]["id"] = f"{xid}:{source['lsn']}"
            record["key"]["seq"] = value["after"]["seq"] = seq
            if source["table"] == "invoice_header":
                value["after"]["revision_id"] = str(uuid4())
    return sorted(records, key=lambda r: r["value"].get("transaction", {}).get(
        "total_order", 0 if r["value"].get("status") == "BEGIN" else 5))


def drill(lab, fixture):
    worker = Worker(lab, drill=True)
    topic = worker.namespace + ".input"
    producer = Producer({**lab.client_config, "acks": "all", "message.timeout.ms": 15000})
    offsets = []

    def send(*rows):
        def delivered(error, message):
            require(error is None, f"Injection failed: {error}")
            offsets.append(message.offset())

        for row in rows:
            producer.produce(topic, value=json.dumps(row).encode(), on_delivery=delivered)
        require(producer.flush(20) == 0, "Injection timed out")
        return offsets[-1]

    def results(channel, count):
        return capture(lab, worker.namespace, channel, count, worker)

    pending = injected(fixture, 9001, 11)
    with worker.run("before-interruption", timeout_ms=180000):
        send(pending[5], pending[3], pending[1], pending[0], pending[4])
        checkpoint = worker.checkpoint_after(f"INPUT {topic} 4 xid=9001 stored=5")
        require(not results("revisions", 0), "Premature emission")
        first_pid = worker.process.pid
        worker.interrupt()
    print(f"Interrupted JVM {first_pid} after {checkpoint}", flush=True)

    with worker.run("restored", timeout_ms=6000, restore=checkpoint):
        worker.wait_log("RESTORED true")
        send(pending[2])
        resume = f"RESUME {topic} 5 xid=9001 buffered=5"
        worker.wait_log(resume)
        recovered = results("revisions", 1)
        require(len(recovered) == 1 and recovered[0]["seq"] == 11, "Recovery did not complete pending revision")
        send(*pending)
        worker.wait_log("DUPLICATE 9001 END")
        send(*injected(fixture, 9001, 12, 10000))
        conflict = injected(fixture, 9002, 13)
        different = deepcopy(conflict[2])
        different["value"]["after"]["net"] += 1
        send(conflict[2], different)
        missing = injected(fixture, 9003, 14)
        send(*missing[1:])
        partial = injected(fixture, 9010, 21)
        send(*partial[:2], *partial[3:])
        send(*injected(fixture, 9011, 11))
        invalid = injected(fixture, 9004, 15)
        invalid[5]["value"]["data_collections"][0]["event_count"] += 1
        send(invalid[5])
        wrong_order = injected(fixture, 9005, 16)
        wrong_order[3]["value"]["transaction"]["data_collection_order"] = 1
        send(*wrong_order)
        wrong_total = injected(fixture, 9006, 17)
        wrong_total[1]["value"]["after"]["gross"] += 1
        send(*wrong_total)
        ambiguous = injected(fixture, 9007, 18)
        ambiguous[0]["value"]["id"] = ambiguous[0]["key"]["id"] = ambiguous[3]["value"]["transaction"]["id"]
        send(*ambiguous)
        foreign = injected(fixture, 9008, 19)
        foreign[1]["value"]["source"]["name"] = "other"
        send(foreign[1])
        delayed = injected(fixture, 9009, 20, -10000)
        send(delayed[0], delayed[2], delayed[4], delayed[5], delayed[1], delayed[1])
        worker.wait_log("DUPLICATE 9009 1")
        sleep(0.6)
        late_offset = send(delayed[3])
        worker.wait_log(f"LATE {late_offset}\n")
        results("revisions", 2)
        worker.wait_log("INPUT " + topic + f" {late_offset} xid=9009 stored=6")
        def both_expired():
            return {item["xid"] for item in results("dlq", 1)
                    if item["reason"] == "incomplete"} == {9003, 9010}

        eventually("missing BEGIN and missing line timeouts", both_expired, timeout=30)
        final_offset = send(missing[0])
        worker.checkpoint_after(f"INPUT {topic} {final_offset} xid=9003")
        errors = results("dlq", 1)
        emitted = results("revisions", 2)
        reasons = [error["reason"] for error in errors]
        required = {"conflicting_slot", "invalid_counts", "invalid_line_order", "invalid_amounts",
                    "ambiguous_membership", "wrong_source", "incomplete", "late_or_reused_xid",
                    "business_conflict"}
        require(required <= set(reasons), f"Missing rejection reasons: {required - set(reasons)}")
        require(any(error["reason"] == "incomplete" and error.get("xid") == 9003 for error in errors),
                "Missing transaction was not retained in the DLQ")
        require([item["seq"] for item in emitted] == [11, 20], "Duplicate or invalid output")
        log = worker.read_log()
        require(log.count("DUPLICATE 9001 ") == 6, "Redelivery failed duplicate checks")
        require(any(item.get("record", {}).get("offset") == final_offset and
                    item["reason"] == "late_or_reused_xid" for item in errors), "Late boundary lost")
        return {"checkpoint": str(checkpoint), "killed_pid": first_pid, "restored_pid": worker.process.pid,
                "resume": resume, "outputs": emitted, "dlq_reasons": reasons,
                "duplicate_count": log.count("DUPLICATE "), "late_offset": late_offset}


def verify(lab):
    lab.initialize()
    with lab.running():
        store, fixture, summary = continuous(lab)
        (lab.root / "fixture.json").write_text(json.dumps(fixture, indent=2), encoding="utf-8")
        lab.stop_broker()
        lab.start_broker()
        baseline = capture(lab, lab.prefix, "baseline", 4)
        revisions = capture(lab, lab.prefix, "revisions", 3)
        require(len(revisions) == 3 and len(baseline) == 4, "Unexpected live record count after broker restart")
        summary["comparison"] = compare(store, baseline, revisions)
        summary["revisions"] = revisions
        print("Persisted outputs agree with offline evidence. Starting isolated fault drill.", flush=True)
        summary["drill"] = drill(lab, fixture)
    summary["checkpoint_bytes"] = tree_size(lab.root / "checkpoints")
    summary["kafka_bytes"] = tree_size(lab.root / "kafka-data")
    report = lab.root / "m3-results.json"
    report.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"Verified M3. Report at {report}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_arguments(parser)
    args = parser.parse_args()
    verify(Lab(args.root, args.tools, args.pg_bin))


if __name__ == "__main__":
    main()
