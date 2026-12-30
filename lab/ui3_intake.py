"""Loopback intake API for the UI3 invoice lab."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import re
import shutil
import socket
from threading import Lock
from urllib.parse import urlsplit
from uuid import uuid4

from aegis.m2.exporter import export, publish_file
from aegis.m2.store import EvidenceStore, json_bytes
from lab.aegis_postgres import LocalPostgres
from lab.ui3_dataset import FIELDS, MAX_BYTES, MAX_INVOICES, MAX_ROWS, assess, sample_csv
from lab.ui4_jobs import ExperimentError, RecoveryJobs, readable_report

ROOT = Path(__file__).resolve().parents[1]
RUNS = ROOT / "runs" / "ui3-intake"
API = "/api/intake"
RUN_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
ORIGIN = re.compile(r"http://(?:127\.0\.0\.1|localhost)(?::[0-9]{1,5})?")
LOG = logging.getLogger(__name__)


class RequestError(ValueError):
    def __init__(self, message, status=HTTPStatus.BAD_REQUEST):
        super().__init__(message)
        self.status = status


def postgres_bin(configured):
    executable = "pg_ctl.exe" if os.name == "nt" else "pg_ctl"
    bundled = ROOT / ".venv" / "pg-tools" / "pgsql" / "bin"
    installed = shutil.which(executable)
    candidate = configured or (bundled if (bundled / executable).is_file() else None)
    candidate = candidate or (Path(installed).parent if installed else None)
    if candidate is None:
        return None
    directory = Path(candidate).resolve()
    suffix = ".exe" if os.name == "nt" else ""
    if all((directory / (program + suffix)).is_file() for program in ("pg_ctl", "initdb", "postgres")):
        return directory
    return None


class IntakeJobs:
    def __init__(self, root, pg_bin, executor):
        self.root = root
        self.pg_bin = pg_bin
        self.executor = executor
        self.lock = Lock()
        self.active = None

    def start(self, invoices):
        if self.pg_bin is None:
            raise RequestError("PostgreSQL tools are unavailable. Set AEGIS_PG_BIN and restart intake.",
                               HTTPStatus.SERVICE_UNAVAILABLE)
        with self.lock:
            if self.active is not None:
                raise RequestError("An evidence job is already running. Wait for it to finish.", HTTPStatus.CONFLICT)
            if self.root.resolve() != self.root:
                raise RuntimeError("Intake run directory must stay within the local workspace")
            self.root.mkdir(parents=True, exist_ok=True)
            run_id = str(uuid4())
            directory = self.root / run_id
            directory.mkdir()
            job = {"runId": run_id, "state": "working", "phase": "starting",
                   "invoices": len(invoices), "committed": 0}
            self.active = job
            try:
                self.executor.submit(self._run, directory, invoices)
            except RuntimeError:
                self.active = None
                raise
            return dict(job)

    def status(self, run_id):
        if not RUN_ID.fullmatch(run_id):
            raise RequestError("Evidence run not found.", HTTPStatus.NOT_FOUND)
        with self.lock:
            if self.active is not None and self.active["runId"] == run_id:
                return dict(self.active)
            directory = self.root / run_id
            if directory.resolve() != directory or not directory.is_dir():
                raise RequestError("Evidence run not found.", HTTPStatus.NOT_FOUND)
            status = directory / "result.json"
            if not status.is_file() or status.resolve() != status:
                return {"runId": run_id, "state": "failed",
                        "message": "This run ended without a completed evidence receipt. Start a fresh run."}
            result = json.loads(status.read_bytes())
            if result["runId"] != run_id:
                raise RuntimeError("Stored evidence result has an unexpected run identity")
            return result

    def _progress(self, **changes):
        with self.lock:
            self.active.update(changes)

    def _run(self, directory, invoices):
        run_id = directory.name
        try:
            outcome = self._establish(directory, invoices)
        except Exception:
            LOG.exception("Source evidence failed for run %s", run_id)
            outcome = {"runId": run_id, "state": "failed",
                       "message": "Source evidence could not be completed. Check the intake terminal and start a fresh run."}
        with self.lock:
            try:
                publish_file(directory / "result.json", json_bytes(outcome))
            except OSError:
                LOG.exception("Could not publish receipt for run %s", run_id)
            finally:
                self.active = None

    def _establish(self, directory, invoices):
        cluster = LocalPostgres(self.pg_bin, directory / "source")
        try:
            cluster.initialize()
            source = cluster.source()
            identity = source.create_run(directory.name)
            self._progress(phase="writing")
            for sequence, invoice in enumerate(invoices, 1):
                result = source.write(identity.run_id, uuid4(), uuid4(), invoice.id, invoice.gross,
                                      invoice.lines, invoice.tax)
                if result != (sequence, True):
                    raise RuntimeError("Unexpected result from the source transaction")
                self._progress(committed=sequence)

            self._progress(phase="exporting")
            store = EvidenceStore(directory / "evidence", identity)
            checkpoint = export(source, store)
            if checkpoint != len(invoices):
                raise RuntimeError("The export did not cover the full imported invoice set")
            actual = source.read_business(identity, checkpoint)
        finally:
            if cluster.marker.is_file():
                cluster.stop()

        self._progress(phase="checking")
        expected = store.expected(checkpoint)
        if {role: table.to_pylist() for role, table in expected.records.items()} != actual:
            raise RuntimeError("The sealed evidence does not match the source invoice tables")
        return {
            "runId": identity.run_id, "state": "ready", "sourceId": identity.source_id,
            "checkpoint": checkpoint, "invoices": len(invoices),
            "lines": sum(len(invoice.lines) for invoice in invoices),
            "workspace": f"runs/ui3-intake/{identity.run_id}",
        }


def get_assessment(body):
    text, mapping = body.get("csv"), body.get("mapping")
    if not isinstance(text, str) or (mapping is not None and
                                    (not isinstance(mapping, dict) or not set(mapping) <= set(FIELDS))):
        raise RequestError("Send CSV text and an optional field mapping.")
    try:
        return assess(text, mapping)
    except UnicodeEncodeError as exc:
        raise RequestError("Use valid UTF-8 text for the CSV.") from exc


class IntakeHandler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(12)
        super().setup()

    def do_GET(self):
        self._handle(self._get)

    def do_POST(self):
        self._handle(self._post)

    def _handle(self, action):
        try:
            port = self.server.server_port
            host = self.headers.get("Host")
            origin = self.headers.get("Origin")
            if host not in (f"127.0.0.1:{port}", f"localhost:{port}") or (origin and not ORIGIN.fullmatch(origin)):
                raise RequestError("The intake API is only available from loopback.", HTTPStatus.FORBIDDEN)
            action(urlsplit(self.path).path)
            return
        except (RequestError, ExperimentError) as exc:
            status, message = exc.status, str(exc)
        except (ConnectionError, TimeoutError):
            self.close_connection = True
            return
        except Exception:
            LOG.exception("Intake request failed")
            status, message = HTTPStatus.INTERNAL_SERVER_ERROR, "The local intake service hit an error."
        try:
            self._json(status, {"error": message})
        except (ConnectionError, TimeoutError):
            self.close_connection = True

    def _get(self, path):
        jobs = self.server.jobs
        if path == f"{API}/config":
            self._json(HTTPStatus.OK, {"maxBytes": MAX_BYTES, "maxRows": MAX_ROWS, "maxInvoices": MAX_INVOICES,
                                      "postgresAvailable": jobs.pg_bin is not None,
                                      "recoveryAvailable": self.server.recovery.available})
        elif path == f"{API}/template":
            self._send(HTTPStatus.OK, sample_csv(2, 42).encode("utf-8"),
                       "text/csv; charset=utf-8", 'attachment; filename="aegis-invoices.csv"')
        elif path.startswith(f"{API}/evidence/"):
            self._json(HTTPStatus.OK, jobs.status(path.removeprefix(f"{API}/evidence/")))
        elif path.startswith(f"{API}/recovery/"):
            self._recovery_report(path.removeprefix(f"{API}/recovery/"))
        else:
            raise RequestError("Intake route not found.", HTTPStatus.NOT_FOUND)

    def _recovery_report(self, tail):
        run_id, separator, filename = tail.partition("/")
        result = self.server.recovery.status(run_id)
        if not separator:
            self._json(HTTPStatus.OK, result)
        elif result["state"] not in ("verified", "refused") or filename not in ("report.json", "report.txt"):
            raise RequestError("A completed recovery report is needed for this download.", HTTPStatus.NOT_FOUND)
        else:
            raw, content_type = ((json_bytes(result), "application/json; charset=utf-8") if filename == "report.json"
                                 else (readable_report(result).encode("utf-8"), "text/plain; charset=utf-8"))
            self._send(HTTPStatus.OK, raw, content_type, f'attachment; filename="aegis-{run_id}-{filename}"')

    def _require_idle(self):
        if self.server.jobs.active is not None or self.server.recovery.active is not None:
            raise RequestError("A lab job is already running. Wait for it to finish.", HTTPStatus.CONFLICT)

    def _post(self, path):
        if path not in (f"{API}/sample", f"{API}/inspect", f"{API}/evidence", f"{API}/recovery"):
            raise RequestError("Intake route not found.", HTTPStatus.NOT_FOUND)
        body = self._body()
        if path == f"{API}/recovery":
            run_id, scenario = body.get("runId"), body.get("scenario")
            if not isinstance(run_id, str) or not isinstance(scenario, str):
                raise RequestError("Choose a sealed dataset and recovery scenario.")
            with self.server.admission:
                self._require_idle()
                started = self.server.recovery.start(self.server.jobs.status(run_id), scenario)
            self._json(HTTPStatus.ACCEPTED, started)
            return
        if path == f"{API}/sample":
            count, seed = body.get("count"), body.get("seed")
            if type(count) is not int or not 1 <= count <= 100 or type(seed) is not int or not 0 <= seed <= 999_999:
                raise RequestError("Choose 1 to 100 invoices and a seed from 0 to 999999.")
            text = sample_csv(count, seed)
            self._json(HTTPStatus.OK, {"csv": text, "report": assess(text).report()})
            return
        assessment = get_assessment(body)
        if path == f"{API}/inspect":
            self._json(HTTPStatus.OK, assessment.report())
        elif not assessment.invoices:
            self._json(HTTPStatus.UNPROCESSABLE_ENTITY,
                       {"error": "Resolve the dataset findings before starting source evidence.",
                        "report": assessment.report()})
        else:
            with self.server.admission:
                self._require_idle()
                started = self.server.jobs.start(assessment.invoices)
            self._json(HTTPStatus.ACCEPTED, started)

    def _body(self):
        if self.headers.get_content_type() != "application/json":
            raise RequestError("Send an application/json request.", HTTPStatus.UNSUPPORTED_MEDIA_TYPE)
        length = self.headers.get("Content-Length", "")
        if self.headers.get("Transfer-Encoding") or not re.fullmatch(r"[0-9]{1,8}", length):
            raise RequestError("Send a bounded request with Content-Length.")
        size = int(length)
        if size > MAX_BYTES * 6 + 8_192:
            raise RequestError("The intake request exceeds the size limit.", HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
        try:
            body = json.loads(self.rfile.read(size).decode("utf-8"))
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise RequestError("Send a valid UTF-8 JSON object.") from exc
        if not isinstance(body, dict):
            raise RequestError("Send a JSON object.")
        return body

    def _json(self, status, value):
        self._send(status, json_bytes(value), "application/json; charset=utf-8")

    def _send(self, status, payload, content_type, disposition=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if disposition:
            self.send_header("Content-Disposition", disposition)
        self.end_headers()
        self.wfile.write(payload)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", default=os.environ.get("AEGIS_PG_BIN"))
    parser.add_argument("--port", type=int, default=8873)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with ThreadPoolExecutor(max_workers=1) as executor, IntakeServer(
        ("127.0.0.1", args.port), IntakeHandler
    ) as server:
        server.jobs = IntakeJobs(RUNS, postgres_bin(args.pg_bin), executor)
        server.admission = Lock()
        server.recovery = RecoveryJobs(ROOT / "runs" / "ui4-recovery", server.jobs, executor, RUN_ID)
        print(f"AEGIS intake API listening on http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


class IntakeServer(ThreadingHTTPServer):
    allow_reuse_address = False

    def server_bind(self):
        if os.name == "nt":
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


if __name__ == "__main__":
    main()
