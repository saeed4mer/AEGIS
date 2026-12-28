"""Verify a fresh M3A lab using real PostgreSQL, Kafka and Debezium processes."""

import argparse
from contextlib import closing
from dataclasses import asdict, dataclass
import json
from pathlib import Path
from subprocess import run
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from psycopg2.errors import InsufficientPrivilege

from aegis.m2.exporter import export
from aegis.m2.source import Source, write_invoice
from aegis.m2.store import EvidenceStore
from lab.aegis_cdc import (
    COLLECTIONS, CONNECTOR, CONNECT_TOPICS, PUBLICATION, ROLE, SLOT, SMOKE_TOPIC,
    Lab, add_lab_arguments, eventually,
)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


@dataclass(frozen=True)
class Invoice:
    invoice_id: int
    request_id: str
    revision_id: str
    line_nets: tuple

    @classmethod
    def sample(cls, invoice_id):
        return cls(invoice_id, str(uuid4()), str(uuid4()), (invoice_id * 20, invoice_id * 40))

    def args(self, identity):
        net = sum(self.line_nets)
        tax = net // 20
        return identity.run_id, self.request_id, self.revision_id, self.invoice_id, net + tax, self.line_nets, tax


def publication_and_permissions(lab):
    source = lab.postgres.source()
    with closing(source.connect("admin")) as conn, conn.cursor() as cur:
        cur.execute("SHOW wal_level")
        require(cur.fetchone()[0] == "logical", "PostgreSQL WAL must be logical")
        cur.execute("SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = %s",
                    (PUBLICATION,))
        require({row[0] for row in cur} == set(COLLECTIONS), "Publication must contain only the invoice tables")
        cur.execute("SELECT rolreplication, rolsuper, rolcreaterole, rolcreatedb, rolbypassrls "
                    "FROM pg_roles WHERE rolname = %s", (ROLE,))
        require(cur.fetchone() == (True, False, False, False, False), "Unexpected CDC role attributes")
        cur.execute("SELECT plugin, database, slot_type, active FROM pg_replication_slots WHERE slot_name = %s",
                    (SLOT,))
        require(cur.fetchone() == ("pgoutput", "aegis_m2", "logical", False), "Unexpected fresh CDC slot")

    creds = lab.postgres.root / "access" / "cdc" / "credentials.json"
    with closing(Source.from_credentials(creds).connect("cdc")) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for query in (
                "SELECT * FROM business.invoice_header LIMIT 0",
                "SELECT * FROM business.invoice_line LIMIT 0",
                "SELECT * FROM business.invoice_tax LIMIT 0",
            ):
                cur.execute(query)
            for query in (
                "SELECT * FROM audit.outbox LIMIT 0",
                "SELECT * FROM business.run_counter LIMIT 0",
                "UPDATE business.invoice_header SET gross = gross WHERE false",
            ):
                try:
                    cur.execute(query)
                except InsufficientPrivilege:
                    continue
                raise RuntimeError(f"CDC role unexpectedly authorized for {query}")


def slot_state(lab):
    with closing(lab.postgres.source().connect("admin")) as conn, conn.cursor() as cur:
        cur.execute("SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = %s",
                    (SLOT,))
        active, lsn = cur.fetchone()
        return {"active": active, "confirmed_flush_lsn": lsn}


def wait_for_offset(lab, minimum_lsn):
    def persisted():
        offsets = lab.rest(f"/connectors/{CONNECTOR}/offsets")["offsets"]
        if offsets and offsets[0]["offset"].get("lsn_commit", 0) >= minimum_lsn:
            return offsets
        return False

    return eventually(f"durable Connect offset at or past LSN {minimum_lsn}", persisted)


def poll(consumer, deadline):
    while monotonic() < deadline:
        message = consumer.poll(0.5)
        if message is not None:
            if message.error():
                raise KafkaException(message.error())
            return message
    raise TimeoutError("Timed out consuming the expected Kafka records")


def consume_cdc(lab, offsets, count):
    with closing(Consumer({**lab.client_config, "group.id": "aegis-cdc-verification",
                           "enable.auto.commit": False, "auto.offset.reset": "error"})) as consumer:
        consumer.assign([TopicPartition(topic, 0, offset) for topic, offset in offsets.items()])
        records = []
        deadline = monotonic() + 60
        for _ in range(count):
            msg = poll(consumer, deadline)
            require(msg.partition() == 0 and msg.offset() == offsets[msg.topic()], "Unexpected Kafka coordinates")
            offsets[msg.topic()] = msg.offset() + 1
            records.append({"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                            "key": json.loads(msg.key()), "value": json.loads(msg.value())})
        return records


def high_watermarks(lab):
    with closing(Consumer({**lab.client_config, "group.id": "aegis-watermarks",
                           "enable.auto.commit": False})) as consumer:
        return {topic: consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]
                for topic in lab.topics}


def check_revision(lab, records, identity, invoice, seq, *, snapshot=False):
    rows = [record for record in records if record["topic"] != lab.topics[-1]]
    _, _, revision, invoice_id, gross, nets, tax = invoice.args(identity)
    expected = {
        COLLECTIONS[0]: [{"invoice_id": invoice_id, "revision_id": revision, "gross": gross, "currency": "AED"}],
        COLLECTIONS[1]: [{"line": number, "net": net} for number, net in enumerate(nets, 1)],
        COLLECTIONS[2]: [{"tax": tax}],
    }
    orders = []
    collection_orders = {}
    row_lsns = []
    source_xids = set()
    for record in rows:
        value = record["value"]
        source, row, key = value["source"], value["after"], record["key"]
        collection = f"{source['schema']}.{source['table']}"
        require(source["name"] == lab.prefix and source["db"] == "aegis_m2" and
                record["topic"] == f"{lab.prefix}.{collection}", "Unexpected Debezium source identity")
        require(value["before"] is None and value["op"] == ("r" if snapshot else "c"),
                f"Unexpected CDC operation for sequence {seq}")
        require(row["run_id"] == identity.run_id and row["seq"] == seq, "Unexpected business run or sequence")
        expected_key = {"run_id": identity.run_id, "seq": seq}
        if collection == COLLECTIONS[1]:
            expected_key["line"] = row["line"]
        require(key == expected_key, "Kafka message key differs from PostgreSQL primary key")
        pending = expected[collection]
        require(pending, f"Unexpected extra business row {collection}: {key}")
        projection = {field: row[field] for field in pending[0]}
        require(projection in pending, f"Unexpected business row {collection}: {key}")
        pending.remove(projection)
        if snapshot:
            snapshot_markers = {"first", "first_in_data_collection", "true", "last_in_data_collection", "last"}
            require(value["transaction"] is None and source["snapshot"] in snapshot_markers,
                    "Initial read must have a snapshot marker and no streaming transaction metadata")
        else:
            require(source["snapshot"] == "false" and isinstance(source["lsn"], int),
                    "Streaming row must carry a WAL position and streaming marker")
            tx = value["transaction"]
            require(tx["id"] == f"{source['txId']}:{source['lsn']}", "Row transaction ID has the wrong XID or LSN")
            row_lsns.append(source["lsn"])
            source_xids.add(source["txId"])
            orders.append(tx["total_order"])
            collection_orders.setdefault(collection, []).append(tx["data_collection_order"])
    require(all(not pending for pending in expected.values()), "Missing expected business rows")

    boundaries = [record for record in records if record["topic"] == lab.topics[-1]]
    if snapshot:
        require(not boundaries, "Initial snapshot emitted a transaction boundary")
        return None
    require(len(boundaries) == 2, "Expected one BEGIN and one END")
    begin, end = (record["value"] for record in boundaries)
    require(begin["status"] == "BEGIN" and end["status"] == "END", "Boundary order or status mismatch")
    begin_xid, begin_lsn = map(int, begin["id"].split(":"))
    end_xid, end_lsn = map(int, end["id"].split(":"))
    require(source_xids == {begin_xid} == {end_xid}, "Row XIDs disagree with transaction boundaries")
    require(begin_lsn <= min(row_lsns) <= max(row_lsns) < end_lsn, "Row WAL positions are outside the transaction")
    require(all(record["key"] == {"id": record["value"]["id"]} for record in boundaries), "Boundary key mismatch")
    require(begin["event_count"] is None and begin["data_collections"] is None, "Unexpected BEGIN counts")
    require(end["event_count"] == len(rows), "END row count mismatch")
    counts = {entry["data_collection"]: entry["event_count"] for entry in end["data_collections"]}
    require(len(counts) == len(end["data_collections"]) and
            counts == {name: len(values) for name, values in collection_orders.items()},
            "END collection counts mismatch")
    require(sorted(orders) == list(range(1, len(rows) + 1)), "Transaction total_order has gaps or duplicates")
    for values in collection_orders.values():
        require(sorted(values) == list(range(1, len(values) + 1)), "Collection order has gaps or duplicates")
    return {"xid": end_xid, "begin_id": begin["id"], "end_id": end["id"],
            "event_count": end["event_count"], "commit_lsn": end_lsn}


def produce_smoke(lab, value, offset):
    producer = Producer({**lab.client_config, "acks": "all", "message.timeout.ms": 15000})
    delivered = []
    producer.produce(SMOKE_TOPIC, key=b"probe", value=value, on_delivery=lambda error, msg: delivered.append(
        (error, msg.partition(), msg.offset())
    ))
    require(producer.flush(20) == 0 and delivered == [(None, 0, offset)], "Kafka smoke producer failed")


def consume_smoke(lab, value, offset):
    with closing(Consumer({**lab.client_config, "group.id": "aegis-smoke-readers",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest"})) as consumer:
        consumer.subscribe([SMOKE_TOPIC])
        msg = poll(consumer, monotonic() + 30)
        require((msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value()) ==
                (SMOKE_TOPIC, 0, offset, b"probe", value), "Kafka smoke consumer did not read the expected record")
        result = consumer.commit(message=msg, asynchronous=False)
        require(len(result) == 1 and not result[0].error and result[0].offset == offset + 1,
                "Kafka consumer group offset commit failed")


def resources(lab):
    with closing(lab.postgres.source().connect("admin")) as conn, conn.cursor() as cur:
        cur.execute("SELECT pid FROM pg_stat_activity WHERE pid <> pg_backend_pid()")
        postgres_pids = {row[0] for row in cur}
    pidfile = lab.postgres.data / "postmaster.pid"
    postgres_pids.add(int(pidfile.read_text(encoding="ascii").splitlines()[0]))
    services = {pid: "postgres" for pid in postgres_pids} | {lab.broker.pid: "broker", lab.worker.pid: "connect"}
    pids = ",".join(str(pid) for pid in services)
    command = (f"Get-Process -Id {pids} | Select-Object Id,WorkingSet64,PrivateMemorySize64,"
               "CPU | ConvertTo-Json -Compress")
    result = run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
                 capture_output=True, text=True, check=True, timeout=20)
    processes = json.loads(result.stdout)
    require({entry["Id"] for entry in processes} == set(services), "A service exited during measurement")
    return [{"service": services[entry["Id"]], **entry} for entry in processes]


def tree_size(root):
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def verify(lab):
    lab.initialize()
    source = lab.postgres.source()
    offsets = dict.fromkeys(lab.topics, 0)
    stages = {}
    messages = {}
    with lab.running():
        publication_and_permissions(lab)
        print("Logical WAL, publication, slot and restricted SQL grants verified", flush=True)
        produce_smoke(lab, b"before-restart", 0)
        consume_smoke(lab, b"before-restart", 0)
        identity = source.create_run(uuid4())
        auditor = Source.from_credentials(lab.postgres.root / "access" / "auditor" / "credentials.json")
        store = EvidenceStore(lab.root / "evidence", identity)
        snapshot, live, rolled_back, fence, backlog = (Invoice.sample(n) for n in (101, 202, 999, 303, 404))
        require(source.write(*snapshot.args(identity)) == (1, True), "Could not seed snapshot")
        lab.start_worker()
        eventually("active replication slot", lambda: slot_state(lab)["active"])
        messages["initial_snapshot"] = consume_cdc(lab, offsets, 4)
        check_revision(lab, messages["initial_snapshot"], identity, snapshot, 1, snapshot=True)
        require(high_watermarks(lab) == offsets, "Unexpected records during initial snapshot")
        print("Initial snapshot read all four preexisting rows", flush=True)

        require(source.write(*live.args(identity)) == (2, True), "Live invoice did not commit at sequence 2")
        messages["live_commit"] = consume_cdc(lab, offsets, 6)
        stages["live_commit"] = check_revision(lab, messages["live_commit"], identity, live, 2)

        with closing(source.connect("writer")) as conn, conn.cursor() as cur:
            require(write_invoice(cur, *rolled_back.args(identity)) == (3, True), "Rollback invoice did not stage")
            cur.execute("SELECT pg_current_xact_id()::text")
            rollback_xid = int(cur.fetchone()[0])
            conn.rollback()
        require(source.write(*fence.args(identity)) == (3, True), "Rollback consumed a committed sequence")
        messages["after_rollback"] = consume_cdc(lab, offsets, 6)
        stages["after_rollback"] = check_revision(lab, messages["after_rollback"], identity, fence, 3)
        before_restart = wait_for_offset(lab, stages["after_rollback"]["commit_lsn"])
        slot_before = slot_state(lab)
        require(high_watermarks(lab) == offsets, "Unexpected Kafka records after the rollback fence")
        require(export(auditor, store) == 3, "Independent evidence exporter did not reach cut 3")
        print(f"Live commit and rollback fence verified. Rolled-back PostgreSQL XID {rollback_xid}", flush=True)

        lab.stop_worker()
        eventually("inactive replication slot", lambda: not slot_state(lab)["active"])
        require(source.write(*backlog.args(identity)) == (4, True), "Outage invoice did not commit at sequence 4")
        require(high_watermarks(lab) == offsets, "Business records arrived while Kafka Connect was stopped")
        lab.start_worker()
        messages["after_worker_restart"] = consume_cdc(lab, offsets, 6)
        stages["after_worker_restart"] = check_revision(lab, messages["after_worker_restart"], identity, backlog, 4)
        after_restart = wait_for_offset(lab, stages["after_worker_restart"]["commit_lsn"])
        slot_after = slot_state(lab)
        require(after_restart[0]["partition"] == before_restart[0]["partition"] and
                after_restart[0]["offset"]["lsn_commit"] > before_restart[0]["offset"]["lsn_commit"],
                "Connect did not advance the persisted source partition offset")
        require(high_watermarks(lab) == offsets, "Extra CDC output observed after Connect restart")
        require(rollback_xid not in {stage["xid"] for stage in stages.values()}, "Rolled-back XID was published")
        require(export(auditor, store) == 4, "Independent evidence exporter did not reach cut 4")
        metadata = AdminClient(lab.client_config).list_topics(timeout=10)
        expected_topics = set(lab.topics) | set(CONNECT_TOPICS) | {SMOKE_TOPIC, "__consumer_offsets"}
        require(set(metadata.topics) == expected_topics, "Unexpected Kafka topic, including possible audit CDC")
        topics = {name: len(topic.partitions) for name, topic in metadata.topics.items()}
        print("Worker resumed its persisted offset and delivered the outage commit", flush=True)
        sample = resources(lab)

        lab.stop_worker()
        lab.stop_broker()
        lab.start_broker()
        require(high_watermarks(lab) == offsets, "CDC high watermarks changed after Kafka restart")
        # Reread the first CDC ranges from persisted Kafka logs as well as the group offset.
        persisted_records = consume_cdc(lab, dict.fromkeys(lab.topics, 0), sum(offsets.values()))
        expected_records = [record for batch in messages.values() for record in batch]
        by_position = lambda record: (record["topic"], record["partition"], record["offset"])
        require(sorted(persisted_records, key=by_position) == sorted(expected_records, key=by_position),
                "Persisted Kafka records differ after broker restart")
        produce_smoke(lab, b"after-restart", 1)
        consume_smoke(lab, b"after-restart", 1)
        print("Kafka restart preserved CDC records and the committed smoke consumer-group offset", flush=True)

    require(not lab.postgres.running(), "PostgreSQL still running during the evidence read")
    evidence = store.prefix()
    require(evidence.head == 4 and [row["invoice_id"] for row in evidence.records] == [101, 202, 303, 404],
            "Offline audit evidence is missing or includes the rolled-back invoice")
    summary = {
        "identity": asdict(identity),
        "topics_partitions": topics,
        "cdc_end_offsets": offsets,
        "transactions": stages,
        "rolled_back_xid": rollback_xid,
        "connect_offsets_before_restart": before_restart,
        "connect_offsets_after_restart": after_restart,
        "slot_before_restart": slot_before,
        "slot_after_restart": slot_after,
        "offline_evidence_head": evidence.head,
        "process_sample": sample,
        "disk_bytes_after_shutdown": {
            name: tree_size(lab.root / name) for name in ("postgres", "kafka-data", "logs", "evidence")
        },
    }
    (lab.root / "cdc-events.json").write_text(json.dumps(messages, indent=2) + "\n", encoding="utf-8")
    (lab.root / "verification.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"Verified offline audit evidence through cut {evidence.head}. Results in {lab.root}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_arguments(parser)
    args = parser.parse_args()
    verify(Lab(args.root, args.tools, args.pg_bin))


if __name__ == "__main__":
    main()
