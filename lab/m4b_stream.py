"""Supervise the local history writer and capture exact Kafka input boundaries."""

import argparse
import base64
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen, TimeoutExpired
from time import monotonic

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pyiceberg.exceptions import NamespaceAlreadyExistsError

from aegis.history import Candidate, Pin, TABLES, inventory_candidate, verify
from aegis.history_coverage import CHANNELS, WRITER_INPUTS
from aegis.lakehouse_schema import HISTORY_NAMESPACE, HISTORY_PROPERTIES, HISTORY_SCHEMAS
from aegis.m2.store import EvidenceStore, Identity
from lab.aegis_cdc import Lab, add_lab_arguments, eventually
from lab.m3_stream import Worker
from lab.m4a_services import REST, RUNTIME, S3, WAREHOUSE, catalog, client_environment, credentials

STREAM = RUNTIME / "stream"


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def unique_fields(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return values


def reject_json_constant(value):
    raise ValueError(f"Non-JSON number {value}")


def ensure_topics(lab, prefix, channels):
    admin = AdminClient(lab.client_config)
    settings = {"retention.ms": "604800000", "retention.bytes": "67108864", "segment.bytes": "8388608"}
    names = [NewTopic(f"{prefix}.{channel}", 1, 1, config=settings) for channel in channels]
    for future in admin.create_topics(names, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    def visible():
        metadata = admin.list_topics(timeout=5).topics
        for item in names:
            topic = metadata.get(item.topic)
            if topic is None or not topic.partitions:
                return False
            if topic.error or set(topic.partitions) != {0}:
                raise ValueError(f"Expected one partition for {item.topic}")
            if topic.partitions[0].leader < 0:
                return False
        return True

    # Kafka can acknowledge topic creation before the broker publishes its metadata.
    eventually(f"Kafka topic metadata for {prefix}", visible, timeout=30)


def ensure_tables(client, namespace):
    try:
        client.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
    for name, schema in HISTORY_SCHEMAS.items():
        identifier = namespace, name
        table = (client.load_table(identifier) if client.table_exists(identifier) else
                 client.create_table(identifier, schema, properties=HISTORY_PROPERTIES))
        if (table.schema().as_struct() != schema.as_struct()
                or set(table.schema().identifier_field_ids) != set(schema.identifier_field_ids)
                or not table.spec().is_unpartitioned() or table.metadata.format_version != 2
                or table.properties.get("aegis.history.contract-version") != "1"):
            raise ValueError(f"Incompatible write schema for {namespace}.{name}")


@dataclass(frozen=True)
class JobSpec:
    source_id: str
    run_id: str
    topic_prefix: str
    namespace: str
    group: str
    baseline_cut: int
    baseline_end: int
    brokers: str
    checkpoints: str
    catalog: str = REST
    s3: str = S3
    warehouse: str = WAREHOUSE

    @property
    def identity(self):
        return Identity(self.source_id, self.run_id)


class HistoryWorker(Worker):
    def __init__(self, lab, root, keys, spec):
        self.lab, self.root, self.keys, self.spec = lab, root.resolve(), keys, spec
        self.checkpoints = Path(spec.checkpoints)
        self.root.mkdir(parents=True, exist_ok=True)
        self.checkpoints.mkdir(parents=True, exist_ok=True)
        path = self.root / "job.json"
        if path.exists() and read(path) != asdict(spec):
            raise ValueError("Restore requires the original job identity, routes and baseline fence")
        save(path, asdict(spec))

    @contextmanager
    def run(self, label, *, restore=None):
        self.log = self.root / f"flink-{label}.log"
        self.interrupted = False
        opened = (self.root / "started").exists()
        if opened != (restore is not None):
            raise ValueError("A returning writer must supply its retained checkpoint")
        if restore is not None:
            restore = Path(restore).resolve(strict=True)
            if restore.name != "_metadata" or not restore.is_relative_to(self.checkpoints.resolve()):
                raise ValueError("Checkpoint must belong to this writer's checkpoint directory")
        classes = STREAM / "build" / "classes"
        command = [str(self.lab.java), "-Xms64m", "-Xmx352m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=2",
                   "-XX:MaxDirectMemorySize=160m", "-XX:+ExitOnOutOfMemoryError", f"-Djava.io.tmpdir={self.root}",
                   "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", f"{classes};{STREAM / 'runtime' / '*'}",
                   "aegis.history.HistoryJob", str(self.root / "job.json")]
        if restore is not None:
            command.append(str(restore))
        objects = self.keys["objects"]
        env = dict(client_environment(self.keys), AWS_ACCESS_KEY_ID=objects["accessKey"],
                   AWS_SECRET_ACCESS_KEY=objects["secretKey"], AWS_REGION="us-east-1")
        # Explicit long-lived local keys have no STS session token.
        env.pop("AWS_SESSION_TOKEN", None)
        with self.log.open("wb") as log:
            self.process = Popen(command, cwd=self.root, env=env, stdin=PIPE, stdout=log, stderr=STDOUT)
            try:
                self.wait_log("JOB ")
                (self.root / "started").touch()
                yield self
            finally:
                self.process.stdin.close()
                try:
                    self.process.wait(timeout=35)
                except TimeoutExpired:
                    self.interrupt()
                    raise
            if not self.interrupted and self.process.returncode:
                raise RuntimeError(f"Flink shutdown failed. Inspect {self.log}")


def kafka_config(lab, group):
    return {**lab.client_config, "group.id": group, "enable.auto.commit": False, "enable.partition.eof": True}


def partition_window(consumer, topic):
    partition = TopicPartition(topic, 0)
    def ready():
        try:
            return consumer.get_watermark_offsets(partition, timeout=4)
        except KafkaException as error:
            if error.args[0].code() not in (KafkaError.LEADER_NOT_AVAILABLE, KafkaError.NOT_LEADER_FOR_PARTITION,
                                            KafkaError._TIMED_OUT, KafkaError._TRANSPORT):
                raise
            return None

    low, high = eventually(f"Kafka leader for {topic}", ready, timeout=30)
    if low != 0 or high < low:
        raise ValueError(f"Kafka retention truncated {topic}")
    return high


def raw_records(consumer, topic, high):
    consumer.assign([TopicPartition(topic, 0, 0)])
    rows = []
    deadline = monotonic() + 40
    while len(rows) < high:
        if monotonic() > deadline:
            raise TimeoutError(f"Incomplete bounded capture of {topic}")
        record = consumer.poll(0.5)
        if record is None:
            continue
        if record.error() or record.topic() != topic or record.partition() != 0 or record.offset() != len(rows):
            raise ValueError(f"Unexpected Kafka position while reading {topic}: {record.error()}")
        rows.append((record.key(), record.value()))
    return rows


def committed(lab, spec):
    partitions = [TopicPartition(f"{spec.topic_prefix}.{channel}", 0) for channel in WRITER_INPUTS]
    with closing(Consumer(kafka_config(lab, spec.group))) as consumer:
        offsets = consumer.committed(partitions, timeout=10)
    return {part.topic.rsplit(".", 1)[1]: max(0, part.offset) for part in offsets if not part.error}


def capture_closed(lab, spec, input_through):
    offsets = committed(lab, spec)
    with closing(Consumer(kafka_config(lab, spec.group + ".audit"))) as consumer:
        topics = {channel: f"{spec.topic_prefix}.{channel}" for channel in CHANNELS}
        highs = {channel: partition_window(consumer, name) for channel, name in topics.items()}
        channels = {}
        for channel, topic in topics.items():
            records = []
            for offset, (key, wire) in enumerate(raw_records(consumer, topic, highs[channel])):
                record = {"offset": offset, "key": key.decode("utf-8", errors="replace") if key else None}
                try:
                    record["body"] = json.loads(wire, object_pairs_hook=unique_fields,
                                                parse_constant=reject_json_constant) if wire is not None else None
                except (UnicodeError, ValueError):
                    record["body"] = None
                    record["undecodable_value"] = base64.b64encode(wire).decode("ascii")
                records.append(record)
            channels[channel] = {"topic": topic, "partition": 0, "start": 0, "end": highs[channel],
                                 "records": records}
            if channel in WRITER_INPUTS:
                channels[channel]["checkpoint_offset"] = offsets[channel]
        if highs != {channel: partition_window(consumer, name) for channel, name in topics.items()}:
            raise RuntimeError("Kafka advanced during the closed-range capture")
    return {"schema_version": 1, **asdict(spec.identity), "baseline_cut": spec.baseline_cut,
            "baseline_end": spec.baseline_end, "input_through": input_through, "input_closed": True,
            "group": spec.group, "topic_prefix": spec.topic_prefix, "channels": channels}


def await_input(lab, worker, **ends):
    def ready():
        worker.read_log()
        observed = committed(lab, worker.spec)
        return observed if all(observed.get(channel, -1) >= end for channel, end in ends.items()) else None

    return eventually(f"Flink checkpointed input offsets {ends}", ready, timeout=75)


def load_candidate(path):
    value = read(path)
    return Candidate(value["through"], {role: Pin(**pin) for role, pin in value["pins"].items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    write = sub.add_parser("write")
    add_lab_arguments(write)
    for command in (write, sub.add_parser("pin"), sub.add_parser("verify")):
        command.add_argument("--lakehouse", required=True, type=Path)
        command.add_argument("--state", required=True, type=Path)
    write.add_argument("--run-id", required=True)
    write.add_argument("--baseline-cut", required=True, type=int)
    write.add_argument("--baseline-end", required=True, type=int)
    write.add_argument("--restore", type=Path)
    freeze = sub.add_parser("capture")
    add_lab_arguments(freeze)
    freeze.add_argument("--state", required=True, type=Path)
    freeze.add_argument("--input-through", required=True, type=int)
    freeze.add_argument("--closed", required=True, action="store_true", help="Confirm all producers and the writer are stopped")
    freeze.add_argument("--output", required=True, type=Path)
    pin = sub.choices["pin"]
    pin.add_argument("--through", required=True, type=int)
    pin.add_argument("--output", required=True, type=Path)
    pin.add_argument("--snapshots", nargs=3, metavar=("HEADER", "LINE", "TAX"))
    check = sub.choices["verify"]
    check.add_argument("--capture", required=True, type=Path)
    check.add_argument("--evidence", required=True, type=Path)
    check.add_argument("--candidate", required=True, type=Path, action="append")
    check.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.action == "write":
        lab = Lab(args.root, args.tools, args.pg_bin)
        keys = credentials(args.lakehouse)
        client = catalog(keys, WAREHOUSE)
        ensure_topics(lab, lab.prefix, CHANNELS)
        ensure_tables(client, HISTORY_NAMESPACE)
        if args.restore is None and any(client.load_table((HISTORY_NAMESPACE, name)).current_snapshot()
                                        for name in TABLES.values()):
            raise ValueError("The business tables already contain history. Restore their original writer state.")
        spec = JobSpec(lab.settings["source_id"], args.run_id, lab.prefix, HISTORY_NAMESPACE,
                       lab.prefix + ".history", args.baseline_cut, args.baseline_end,
                       lab.client_config["bootstrap.servers"], str(args.state.resolve() / "checkpoints"))
        spec.identity
        with HistoryWorker(lab, args.state, keys, spec).run("local", restore=args.restore):
            input("Press Enter to stop the Iceberg history writer.\n")
        return

    spec = JobSpec(**read(args.state / "job.json"))
    if args.action == "capture":
        lab = Lab(args.root, args.tools, args.pg_bin)
        if lab.client_config["bootstrap.servers"] != spec.brokers or lab.settings["source_id"] != spec.source_id:
            raise ValueError("Writer configuration does not match this broker or source")
        save(args.output, capture_closed(lab, spec, args.input_through))
        return

    client = catalog(credentials(args.lakehouse), spec.warehouse)
    if args.action == "pin":
        pins = dict(zip(TABLES, args.snapshots, strict=True)) if args.snapshots is not None else None
        save(args.output, asdict(inventory_candidate(client, spec.namespace, spec.identity, args.through, pins)))
        return
    store = EvidenceStore(args.evidence, spec.identity)
    captured = read(args.capture)
    if captured.get("group") != spec.group or captured.get("topic_prefix") != spec.topic_prefix:
        raise ValueError("Closed capture does not belong to this writer")
    result = verify(client, spec.warehouse, spec.namespace, store, captured,
                    [load_candidate(path) for path in args.candidate], catalog_uri=spec.catalog)
    save(args.output, result)
    raise SystemExit({"VERIFIED": 0, "INVALID": 2, "UNVERIFIABLE": 3, "SEARCH_INCOMPLETE": 3}[result["verdict"]])


if __name__ == "__main__":
    main()
