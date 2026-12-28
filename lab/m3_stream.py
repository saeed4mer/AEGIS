"""Run the single-slot Flink processor against an initialized, running M3A lab."""

import argparse
from contextlib import contextmanager
from pathlib import Path
import re
from subprocess import PIPE, STDOUT, Popen, TimeoutExpired

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from lab.aegis_cdc import Lab, add_lab_arguments, eventually


def provision_topics(lab, drill=False):
    namespace = lab.prefix + (".drill" if drill else "")
    names = ["revisions", "baseline", "dlq"]
    if drill:
        names.append("input")
    retention = {"retention.ms": "604800000", "retention.bytes": "67108864", "segment.bytes": "8388608"}
    admin = AdminClient(lab.client_config)
    topics = [NewTopic(f"{namespace}.{name}", 1, 1, config=retention) for name in names]
    for future in admin.create_topics(topics, request_timeout=20).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return namespace


class Worker:
    def __init__(self, lab, *, drill=False):
        self.lab = lab
        self.namespace = provision_topics(lab, drill)
        self.mode = "drill" if drill else "live"
        self.checkpoints = lab.root / "checkpoints" / self.mode
        self.checkpoints.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def run(self, label, timeout_ms=60000, restore=None):
        build = Path(".venv/flink").resolve()
        self.log = self.lab.root / f"flink-{label}.log"
        self.interrupted = False
        cmd = [str(self.lab.java), "-Xms64m", "-Xmx320m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=2",
               "-XX:MaxDirectMemorySize=128m", "-XX:+ExitOnOutOfMemoryError",
               f"-Djava.io.tmpdir={self.lab.root}", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
               "-cp", f"{build / 'build/classes'};{build / 'runtime/*'}", "aegis.RevisionJob",
               self.lab.client_config["bootstrap.servers"], self.lab.prefix, self.mode,
               str(self.checkpoints), str(timeout_ms)]
        if restore:
            cmd.append(str(Path(restore).resolve(strict=True)))
        with self.log.open("wb") as log:
            self.process = Popen(cmd, cwd=self.lab.root, stdin=PIPE, stdout=log, stderr=STDOUT)
            try:
                self.wait_log("JOB ")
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

    def interrupt(self):
        self.interrupted = True
        self.process.kill()
        self.process.wait(timeout=15)

    def read_log(self):
        if self.process.poll() is not None:
            raise RuntimeError(f"Flink exited with {self.process.returncode}. Inspect {self.log}")
        return self.log.read_text(encoding="utf-8", errors="replace")

    def wait_log(self, text):
        return eventually(f"{text} in {self.log}", lambda: text in self.read_log(), timeout=100)

    def checkpoint_after(self, marker):
        def completed():
            log = self.read_log()
            tail = log.partition(marker)[2]
            for number in reversed(re.findall(r"^SNAPSHOT (\d+)$", tail, re.MULTILINE)):
                if f"COMPLETE {number}\n" in tail:
                    job_id = re.search(r"^JOB ([a-f0-9]+)$", log, re.MULTILINE)[1]
                    metadata = self.checkpoints / job_id / f"chk-{number}" / "_metadata"
                    if metadata.is_file():
                        return metadata
            return None

        return eventually(f"checkpoint after {marker} in {self.log}", completed, timeout=90)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_arguments(parser)
    parser.add_argument("--restore", type=Path)
    args = parser.parse_args()
    lab = Lab(args.root, args.tools, args.pg_bin)
    worker = Worker(lab)
    with worker.run("live", restore=args.restore):
        print(f"Streaming {lab.prefix} to {worker.namespace}.revisions", flush=True)
        input("Press Enter to cancel the Flink job.\n")


if __name__ == "__main__":
    main()
