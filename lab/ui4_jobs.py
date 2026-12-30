"""Schedule one local recovery experiment and expose its durable report."""

from http import HTTPStatus
from importlib.util import find_spec
import json
import logging
import os
from threading import Lock
from uuid import uuid4

from aegis.m2.exporter import publish_file
from aegis.m2.store import json_bytes

LOG = logging.getLogger(__name__)
SCENARIOS = ("partial", "missing-evidence")


class ExperimentError(ValueError):
    def __init__(self, message, status):
        super().__init__(message)
        self.status = status


class RecoveryJobs:
    def __init__(self, root, intake, executor, id_pattern):
        self.root = root
        self.intake = intake
        self.executor = executor
        self.id_pattern = id_pattern
        self.lock = Lock()
        self.active = None
        self.available = self._runtime_available()

    def _runtime_available(self):
        support = self.root.parents[1] / ".venv"
        required = (
            "cdc-tools/jdk-21.0.13.1+2/bin/java.exe", "cdc-tools/kafka_2.13-4.1.1/libs",
            "cdc-tools/plugins/debezium-connector-postgres",
            "flink/build/classes/aegis/RevisionJob.class", "flink/runtime",
            "lakehouse/stream/build/classes/aegis/history/HistoryJob.class", "lakehouse/stream/runtime",
            "lakehouse/seaweedfs-4.59/weed.exe",
        )
        return (os.name == "nt" and self.intake.pg_bin is not None and find_spec("confluent_kafka") is not None
                and all((support / path).exists() for path in required))

    def start(self, receipt, scenario):
        if scenario not in SCENARIOS:
            raise ExperimentError("Choose a supported recovery scenario.", HTTPStatus.BAD_REQUEST)
        if not self.available:
            raise ExperimentError("Install or build the pinned Windows native recovery runtime, then restart the lab.",
                                  HTTPStatus.SERVICE_UNAVAILABLE)
        if receipt["state"] != "ready" or receipt["invoices"] < 2:
            raise ExperimentError("Select a sealed dataset with at least two invoices.", HTTPStatus.UNPROCESSABLE_ENTITY)
        with self.lock:
            if self.active is not None:
                raise ExperimentError("A recovery experiment is already running.", HTTPStatus.CONFLICT)
            if self.root.resolve() != self.root:
                raise RuntimeError("Recovery reports must stay within the local run directory")
            run_id = str(uuid4())
            directory = self.root / run_id
            directory.mkdir(parents=True)
            job = {"runId": run_id, "sourceRunId": receipt["runId"], "scenario": scenario,
                   "state": "working", "phase": "starting"}
            publish_file(directory / "job.json", json_bytes(job))
            self.active = job
            try:
                self.executor.submit(self._run, directory, receipt, scenario)
            except RuntimeError:
                self.active = None
                raise
            return dict(job)

    def status(self, run_id):
        if not self.id_pattern.fullmatch(run_id):
            raise ExperimentError("Recovery experiment not found.", HTTPStatus.NOT_FOUND)
        with self.lock:
            if self.active is not None and self.active["runId"] == run_id:
                return dict(self.active)
            directory = self.root / run_id
            if directory.resolve() != directory or not directory.is_dir():
                raise ExperimentError("Recovery experiment not found.", HTTPStatus.NOT_FOUND)
            marker = directory / "job.json"
            outcome = directory / "result.json"
            if not marker.is_file() or marker.resolve() != marker:
                raise ExperimentError("Recovery experiment not found.", HTTPStatus.NOT_FOUND)
            job = json.loads(marker.read_bytes())
            if job["runId"] != run_id:
                raise RuntimeError("Stored experiment has an unexpected run identity")
            if not outcome.is_file() or outcome.resolve() != outcome:
                return {**job, "state": "failed", "message": "The native run ended without a published report. Start a fresh experiment."}
            report = json.loads(outcome.read_bytes())
            if (report.get("runId"), report.get("sourceRunId"), report.get("scenario")) != (
                run_id, job["sourceRunId"], job["scenario"]
            ):
                raise RuntimeError("Stored report does not match the experiment identity")
            return report

    def _phase(self, phase):
        with self.lock:
            self.active["phase"] = phase

    def _run(self, directory, receipt, scenario):
        run_id = directory.name
        try:
            # Intake remains usable on installations with only the PostgreSQL dependencies.
            from lab.ui4_recovery import run_recovery

            report = run_recovery(run_id, scenario, self.intake.root / receipt["runId"], receipt,
                                  self.intake.pg_bin, self._phase)
        except Exception:
            LOG.exception("Native recovery failed for run %s", run_id)
            report = {"runId": run_id, "sourceRunId": receipt["runId"], "scenario": scenario,
                      "state": "failed", "message": "The native run hit an operational error. Check the local intake terminal and run logs."}
        with self.lock:
            try:
                publish_file(directory / "result.json", json_bytes(report))
            except OSError:
                LOG.exception("Could not publish recovery report for run %s", run_id)
            finally:
                self.active = None


def readable_report(result):
    lines = [
        "AEGIS recovery report",
        f"Experiment {result['runId']}",
        f"Intake receipt {result['sourceRunId']}",
        f"Scenario {result['scenario']}",
        f"Outcome {result['state'].upper()}",
        f"Source cut {result['sourceCut']}",
        f"Selected cut {result['selectedCut'] if result['selectedCut'] is not None else 'None'}",
        f"Verified repaired cut {result['verifiedCut'] if result['verifiedCut'] is not None else 'None'}",
        f"Business release {result['releaseStatus']}",
        f"Elapsed {result['elapsedSeconds']} seconds",
        "",
        "Checks on the newest restored candidate",
    ]
    lines.extend(f"{name}: {verdict}" for name, verdict in result["checks"].items())
    lines.extend(("", "Candidate decisions"))
    for item in result["candidates"]:
        lines.append(f"Cut {item['cut']}: {item['verdict']}. " + ", ".join(item["findings"]))
    if result["replayedRevisions"]:
        lines.extend(("", "Replayed revisions " + ", ".join(map(str, result["replayedRevisions"]))))
    if result["records"]:
        lines.extend(("", "Affected invoice records in AED fils"))
    for row in result["records"]:
        lines.append(f"Invoice {row['invoiceId']}")
        for label in ("original", "restored", "repaired"):
            values = row[label]
            if values is None:
                lines.append(f"  {label}: unavailable")
                continue
            tax = values["taxFils"] if values["taxFils"] is not None else "missing"
            lines.append(f"  {label}: gross {values['grossFils']}, tax {tax}, line nets "
                         + ", ".join(values["lineNetsFils"]))
    if result.get("message"):
        lines.extend(("", result["message"]))
    lines.extend(("", f"Assessment {result['assessmentPath']}"))
    if result["proofPath"]:
        lines.append(f"Repaired proof {result['proofPath']}")
    return "\n".join(lines) + "\n"
