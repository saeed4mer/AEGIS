"""Initialize and run the local M3A PostgreSQL, Kafka and Debezium lab."""

import argparse
from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import socket
from subprocess import DEVNULL, PIPE, STDOUT, Popen, TimeoutExpired, run
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from aegis.m2.source import DATABASE
from lab.aegis_postgres import LocalPostgres


TABLES = ("invoice_header", "invoice_line", "invoice_tax")
COLLECTIONS = tuple(f"business.{table}" for table in TABLES)
PUBLICATION = "aegis_business_cdc"
SLOT = "aegis_business_cdc"
ROLE = "aegis_cdc"
CONNECTOR = "aegis-postgres"
MARKER = "m3a-lab.json"
KAFKA = "kafka_2.13-4.1.1"
JDK = "jdk-21.0.13.1+2"
CONNECT_TOPICS = ("aegis-connect-configs", "aegis-connect-offsets", "aegis-connect-status")
SMOKE_TOPIC = "aegis-smoke"


def eventually(description, check, timeout=60):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        result = check()
        if result:
            return result
        sleep(0.25)
    raise TimeoutError(f"Timed out waiting for {description}")


def free_ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for probe in sockets:
            probe.bind(("127.0.0.1", 0))
        return [probe.getsockname()[1] for probe in sockets]


def write_properties(path, properties):
    path.write_text("".join(f"{key}={value}\n" for key, value in properties.items()), encoding="ascii")


def provision_postgres(postgres, port):
    postgres.initialize(port)
    postgres.stop()
    with (postgres.data / "postgresql.conf").open("a", encoding="ascii") as stream:
        stream.write("\nwal_level = logical\nmax_replication_slots = 1\n"
                     "max_wal_senders = 2\nmax_slot_wal_keep_size = '256MB'\n")

    password = token_urlsafe(32)
    postgres.start()
    try:
        with closing(postgres.source().connect("admin")) as conn, conn, conn.cursor() as cur:
            cur.execute("CREATE ROLE aegis_cdc LOGIN REPLICATION PASSWORD %s", (password,))
            cur.execute("GRANT CONNECT ON DATABASE aegis_m2 TO aegis_cdc")
            cur.execute("GRANT USAGE ON SCHEMA business TO aegis_cdc")
            cur.execute("GRANT SELECT ON business.invoice_header, business.invoice_line, "
                        "business.invoice_tax TO aegis_cdc")
            cur.execute("CREATE PUBLICATION aegis_business_cdc FOR TABLE business.invoice_header, "
                        "business.invoice_line, business.invoice_tax")
            cur.execute("SELECT source_id FROM business.source")
            source_id = cur.fetchone()[0]
        with closing(postgres.source().connect("admin")) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,))
    finally:
        postgres.stop()

    path = postgres.root / "access" / "cdc" / "credentials.json"
    path.parent.mkdir(mode=0o700)
    LocalPostgres._save_credentials(path, port, {ROLE: password})
    return source_id


class Lab:
    def __init__(self, root, tools, pg_bin):
        self.root = Path(root).resolve()
        self.tools = Path(tools).resolve(strict=True)
        self.kafka = self.tools / KAFKA
        self.java = self.tools / JDK / "bin" / "java.exe"
        self.plugins = self.tools / "plugins"
        self.classpath = str(self.kafka / "libs" / "*")
        self.postgres = LocalPostgres(pg_bin, self.root / "postgres")
        self.broker = None
        self.worker = None
        for path in (self.java, self.kafka / "libs", self.plugins / "debezium-connector-postgres"):
            if not path.exists():
                raise FileNotFoundError(path)
        if (self.root / MARKER).is_file():
            self.settings = json.loads((self.root / MARKER).read_text(encoding="utf-8"))

    @property
    def prefix(self):
        return f"aegis_{self.settings['source_id']}"

    @property
    def topics(self):
        return [f"{self.prefix}.{collection}" for collection in COLLECTIONS] + [f"{self.prefix}.transaction"]

    @property
    def client_config(self):
        return {"bootstrap.servers": f"127.0.0.1:{self.settings['broker_port']}"}

    def initialize(self):
        self.root.mkdir(mode=0o700)
        pg_port, broker_port, controller_port, connect_port = free_ports(4)
        source_id = provision_postgres(self.postgres, pg_port)
        self.settings = {"source_id": source_id, "pg_port": pg_port, "broker_port": broker_port,
                         "controller_port": controller_port, "connect_port": connect_port}
        self.initialize_broker()
        bootstrap = self.client_config["bootstrap.servers"]
        write_properties(self.root / "connect.properties", {
            "bootstrap.servers": bootstrap,
            "group.id": "aegis-connect",
            "listeners": f"http://127.0.0.1:{connect_port}",
            "rest.advertised.host.name": "127.0.0.1",
            "config.storage.topic": CONNECT_TOPICS[0],
            "offset.storage.topic": CONNECT_TOPICS[1],
            "status.storage.topic": CONNECT_TOPICS[2],
            "config.storage.replication.factor": 1,
            "offset.storage.replication.factor": 1,
            "status.storage.replication.factor": 1,
            "offset.storage.partitions": 1,
            "status.storage.partitions": 1,
            "offset.flush.interval.ms": 1000,
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter.schemas.enable": "false",
            "plugin.path": self.plugins.as_posix(),
            "topic.creation.enable": "false",
            "config.providers": "env",
            "config.providers.env.class": "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
            "config.providers.env.param.allowlist.pattern": "^AEGIS_CDC_PASSWORD$",
        })
        connector_config = {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "tasks.max": "1",
            "database.hostname": "127.0.0.1",
            "database.port": str(pg_port),
            "database.dbname": DATABASE,
            "database.user": ROLE,
            "database.password": "${env:AEGIS_CDC_PASSWORD}",
            "plugin.name": "pgoutput",
            "publication.name": PUBLICATION,
            "publication.autocreate.mode": "disabled",
            "slot.name": SLOT,
            "slot.drop.on.stop": "false",
            "topic.prefix": self.prefix,
            "table.include.list": ",".join(name.replace(".", "[.]") for name in COLLECTIONS),
            "snapshot.mode": "initial",
            "provide.transaction.metadata": "true",
        }
        (self.root / "connector.json").write_text(json.dumps(connector_config, indent=2) + "\n", encoding="utf-8")
        (self.root / MARKER).write_text(json.dumps(self.settings, indent=2) + "\n", encoding="utf-8")

    def initialize_broker(self):
        controller_port = self.settings["controller_port"]
        bootstrap = self.client_config["bootstrap.servers"]
        write_properties(self.root / "broker.properties", {
            "process.roles": "broker,controller",
            "node.id": 1,
            "controller.quorum.voters": f"1@127.0.0.1:{controller_port}",
            "controller.listener.names": "CONTROLLER",
            "listeners": f"PLAINTEXT://{bootstrap},CONTROLLER://127.0.0.1:{controller_port}",
            "advertised.listeners": f"PLAINTEXT://{bootstrap}",
            "listener.security.protocol.map": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "inter.broker.listener.name": "PLAINTEXT",
            "log.dirs": "kafka-data",
            "auto.create.topics.enable": "false",
            "num.partitions": 1,
            "offsets.topic.num.partitions": 1,
            "offsets.topic.replication.factor": 1,
            "transaction.state.log.num.partitions": 1,
            "transaction.state.log.replication.factor": 1,
            "transaction.state.log.min.isr": 1,
            "group.initial.rebalance.delay.ms": 0,
            "num.network.threads": 2,
            "num.io.threads": 2,
            "log.cleaner.dedupe.buffer.size": 16777216,
            "log.segment.bytes": 8388608,
        })
        self._java_tool("kafka.tools.StorageTool", "format", "--cluster-id",
                        self._java_tool("kafka.tools.StorageTool", "random-uuid").strip(),
                        "--config", "broker.properties")
        run([str(self.java.with_name("javac.exe")), "-proc:none", "-cp", self.classpath, "-d", str(self.root),
             str(Path(__file__).with_name("KafkaLabProcess.java"))], check=True, timeout=30)

    def _java_tool(self, main, *args):
        return run([str(self.java), "-Xmx128m", "-XX:ActiveProcessorCount=2", "-cp", self.classpath,
                    main, *args], cwd=self.root, text=True, stdout=PIPE, check=True, timeout=45).stdout

    def _start_java(self, name, heap, log_config, properties, env=None):
        command = [str(self.java), "-Xms64m", f"-Xmx{heap}m", "-XX:+UseSerialGC",
                   "-XX:ActiveProcessorCount=2", "-XX:+ExitOnOutOfMemoryError",
                   f"-Dlog4j2.configurationFile={self.kafka / 'config' / log_config}",
                   f"-Dkafka.logs.dir={self.root / 'logs'}",
                   "-cp", os.pathsep.join((str(self.root), self.classpath)),
                   "KafkaLabProcess", name, properties]
        with (self.root / f"{name}.console.log").open("ab") as log:
            return Popen(command, cwd=self.root, env=env, stdin=PIPE, stdout=log, stderr=STDOUT)

    @staticmethod
    def _stop_java(process):
        if process is None:
            return
        process.stdin.close()
        try:
            process.wait(timeout=35)
        except TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
            raise RuntimeError("A Kafka process required forced termination")

    def _check_process(self, process, name):
        status = process.poll()
        if status is not None:
            raise RuntimeError(f"{name} exited ({status}). See {self.root / (name + '.console.log')}")

    def start_broker(self):
        if self.broker is not None:
            raise RuntimeError("Broker already started by this supervisor")
        self.broker = self._start_java("broker", 256, "log4j2.yaml", "broker.properties")
        admin = AdminClient({**self.client_config, "log_level": 0})

        def ready():
            self._check_process(self.broker, "broker")
            try:
                return admin.list_topics(timeout=2).controller_id >= 0
            except KafkaException:
                return False

        eventually("Kafka controller", ready)
        retention = {"retention.ms": "604800000", "retention.bytes": "67108864", "segment.bytes": "8388608"}
        topics = [NewTopic(topic, 1, 1, config=retention) for topic in [*self.topics, SMOKE_TOPIC]]
        for topic, result in admin.create_topics(topics, request_timeout=20).items():
            try:
                result.result()
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise RuntimeError(f"Cannot create Kafka topic {topic}") from exc

    def stop_broker(self):
        self._stop_java(self.broker)
        self.broker = None

    def rest(self, path, method="GET", data=None):
        url = f"http://127.0.0.1:{self.settings['connect_port']}{path}"
        payload = None if data is None else json.dumps(data).encode("utf-8")
        request = Request(url, data=payload, method=method, headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=5) as response:
            content = response.read()
        return json.loads(content) if content else None

    def start_worker(self):
        if self.worker is not None:
            raise RuntimeError("Connect worker already started by this supervisor")
        path = self.postgres.root / "access" / "cdc" / "credentials.json"
        password = json.loads(path.read_text(encoding="utf-8"))["passwords"][ROLE]
        self.worker = self._start_java("connect", 256, "connect-log4j2.yaml", "connect.properties",
                                       {**os.environ, "AEGIS_CDC_PASSWORD": password})

        def connectors():
            self._check_process(self.worker, "connect")
            try:
                return {"names": self.rest("/connectors")}
            except HTTPError as exc:
                # Jetty may listen before the /connectors route is registered.
                if exc.code not in (404, 409, 500, 503):
                    raise
                return False
            except (URLError, TimeoutError):
                return False

        if CONNECTOR not in eventually("Connect REST and group assignment", connectors)["names"]:
            config = json.loads((self.root / "connector.json").read_text(encoding="utf-8"))
            def register():
                try:
                    self.rest(f"/connectors/{CONNECTOR}/config", "PUT", config)
                    return True
                except HTTPError as exc:
                    if exc.code == 409:
                        return False
                    details = exc.read().decode("utf-8", errors="replace").replace(password, "[redacted]")
                    raise RuntimeError(f"Connect rejected the connector (HTTP {exc.code}): {details}") from exc

            eventually("Debezium connector registration", register)

        def running():
            self._check_process(self.worker, "connect")
            status = self.rest(f"/connectors/{CONNECTOR}/status")
            components = [status["connector"], *status["tasks"]]
            for component in components:
                if component["state"] == "FAILED":
                    raise RuntimeError(f"Connect task failed. See {self.root / 'connect.console.log'}")
            return len(status["tasks"]) == 1 and all(item["state"] == "RUNNING" for item in components)

        def status_ready():
            try:
                return running()
            except HTTPError as exc:
                if exc.code not in (404, 409):
                    raise
                return False

        eventually("Debezium task", status_ready)

    def stop_worker(self):
        self._stop_java(self.worker)
        self.worker = None

    @contextmanager
    def running(self):
        if not (self.root / MARKER).is_file():
            raise ValueError(f"Expected an initialized M3A lab at {self.root}")
        with ExitStack() as stack:
            self.postgres.start()
            stack.callback(self.postgres.stop)
            stack.callback(self.stop_broker)
            self.start_broker()
            stack.callback(self.stop_worker)
            yield


def add_lab_arguments(parser):
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--tools", type=Path, default=Path(".venv/cdc-tools"))
    parser.add_argument("--pg-bin", type=Path,
                        default=Path(os.environ.get("AEGIS_PG_BIN", ".venv/pg-tools/pgsql/bin")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("init", "serve"))
    add_lab_arguments(parser)
    args = parser.parse_args()
    lab = Lab(args.root, args.tools, args.pg_bin)
    if args.operation == "init":
        lab.initialize()
        print(f"Initialized {lab.root}")
    else:
        with lab.running():
            lab.start_worker()
            print(json.dumps({"settings": lab.settings, "topics": lab.topics}, indent=2))
            try:
                input("Press Enter to stop the lab.\n")
            except (EOFError, KeyboardInterrupt):
                pass


if __name__ == "__main__":
    main()
