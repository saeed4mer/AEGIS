"""Read retained verification reports and the replay ledger for a loopback scrape."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from math import isfinite
from pathlib import Path
import sqlite3
from time import time


VERDICTS = ("VERIFIED", "INVALID", "UNVERIFIABLE", "SEARCH_INCOMPLETE")
ROLES = ("headers", "lines", "tax")
STATES = ("RUNNING", "VERIFIED", "REFUSED", "UNCERTAIN")
METRICS = {
    "assessment_available": "Whether an explicitly configured M5 assessment could be read.",
    "ledger_available": "Whether the M6 ledger could be read.",
    "source_evidence_cut": "Contiguous independently validated audit sequence in the primary assessment.",
    "table_committed_cut": "Per-table cut proved in the latest independently verified report.",
    "verified_cut": "Latest independently verified cut in the configured scope.",
    "recovery_gap_transactions": "Attested source head minus latest independently verified cut.",
    "verification_seconds": "Latest recorded verifier elapsed time by phase.",
    "candidate_search_seconds": "Recorded M5 verification and candidate search including proof frontier and advice.",
    "verification_reports": "Count of currently retained terminal reports by verdict.",
    "refusals": "Count of currently retained non-verified top-level reports by bounded reason.",
    "pending_transactions_available": "Whether live Flink pending transaction state is observable.",
    "dead_letters": "Number of records inside each captured dead-letter window.",
    "replay_attempts": "Retained replay attempts by ledger status.",
    "sink_commit_timestamp_seconds": "Commit time from exact observed repaired Iceberg snapshot metadata.",
    "recovery_execution_seconds": "Latest replay execution duration including its independent verification.",
    "active_manifest_cut": "Committed cut of the approved read-only ledger pointer.",
    "business_release_held": "Whether the recorded business release state is HELD.",
    "observation_timestamp_seconds": "Artifact event timestamp by source.",
    "collection_timestamp_seconds": "Unix timestamp of this scrape.",
}


def read_report(path):
    try:
        with path.open(encoding="utf-8") as stream:
            data = json.load(stream)
            timestamp = path.stat().st_mtime
        if data["verdict"] in VERDICTS and data["release_status"] == "HELD":
            return data, timestamp
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None, None


def read_workspace(path):
    if not path.is_file():
        return None
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            db.execute("BEGIN")
            reports = [json.loads(row[0]) for row in db.execute("SELECT body FROM reports ORDER BY rowid")]
            manifest = db.execute(
                "SELECT m.body, a.activated FROM active p JOIN activations a ON a.serial=p.serial "
                "JOIN manifests m ON m.id=a.manifest").fetchone()
            attempts = dict(db.execute("SELECT status, COUNT(*) FROM attempts GROUP BY status"))
            return reports, (json.loads(manifest[0]), manifest[1]) if manifest else None, attempts
    except (sqlite3.Error, ValueError, OSError):
        return None


def epoch(value):
    return datetime.fromisoformat(value).timestamp()


def refusal(report):
    if report["verdict"] == "SEARCH_INCOMPLETE":
        return "search_incomplete"
    if report["verdict"] == "INVALID":
        return "invalid_candidate"
    if report.get("execution_error"):
        return "execution_uncertain"
    if not report.get("independent_evidence", {}).get("validated_through") and "scenario" in report:
        return "missing_or_damaged_evidence"
    return "insufficient_proof"


def observe(assessments, workspace):
    samples = []

    def add(name, value, **labels):
        if type(value) not in (int, float) or not isfinite(value):
            return
        selector = "{" + ",".join(f'{key}="{value}"' for key, value in labels.items()) + "}" if labels else ""
        samples.append(f"aegis_{name}{selector} {value}")

    read_assessments = [read_report(path) for path in dict.fromkeys(assessments)]
    assessment, stamp = read_assessments[0] if read_assessments else (None, None)
    recorded = read_workspace(workspace / "replay.sqlite")
    reports, manifest, attempts = recorded or ([], None, {})
    if assessment is not None:
        reports = [item for item in reports if item.get("source_run") == assessment.get("source_run")]
        if manifest and manifest[0].get("source_run") != assessment.get("source_run"):
            manifest = None
    add("assessment_available", int(assessment is not None))
    add("ledger_available", int(recorded is not None))
    add("pending_transactions_available", 0)
    head = selected = None
    if assessment:
        proof = assessment["independent_evidence"]
        add("source_evidence_cut", proof["validated_through"])
        head = assessment["repair_advice"]["source_head"]
        selected = assessment["selected_cut"]
        add("verification_seconds", assessment["verification_seconds"], phase="restored")
        add("candidate_search_seconds", assessment["verification_seconds"])
        add("observation_timestamp_seconds", stamp, source="assessment")
        if proof["capture_error"] is None:
            for channel in ("dlq", "quarantine"):
                window = proof["input_fences"].get(channel)
                if window is not None:
                    add("dead_letters", window["end"] - window["start"], channel=channel)
    verified = next((item for item in reversed(reports) if item["verdict"] == "VERIFIED"), None)
    if verified:
        selected = verified["selected_cut"]
        for role in ROLES:
            sequences = set(verified["pins"].get(role, {}).get("observed_sequences", []))
            if selected and sequences == set(range(1, selected + 1)):
                add("table_committed_cut", selected, role=role)
    elif selected is not None:
        candidate = next((item for item in assessment["inventory"]["available_candidates"]
                          if item["through"] == selected), None)
        if candidate:
            for role in ROLES:
                sequences = set(candidate["tables"][role]["restore"]["observed_sequences"])
                if sequences == set(range(1, selected + 1)):
                    add("table_committed_cut", selected, role=role)
    add("verified_cut", selected)
    if type(head) is int and type(selected) is int and head >= selected:
        add("recovery_gap_transactions", head - selected)
    repaired = next((item for item in reversed(reports) if item["kind"] == "repaired"), None)
    if repaired:
        add("observation_timestamp_seconds", epoch(repaired["created_at"]), source="replay_report")
        add("verification_seconds", repaired.get("verification_seconds"), phase="repaired")
    timed = next((item for item in reversed(reports) if "execution_seconds" in item), None)
    if timed:
        add("recovery_execution_seconds", timed["execution_seconds"])
    if manifest and manifest[0]["approval_status"] == "APPROVED" and manifest[0]["mode"] == "read-only":
        add("active_manifest_cut", manifest[0]["verified_cut"])
        add("observation_timestamp_seconds", epoch(manifest[1]), source="approval")
    try:
        sink = json.loads((workspace / "sink-observation.json").read_text(encoding="utf-8"))
        if verified and sink["report_id"] == verified["report_id"]:
            add("sink_commit_timestamp_seconds", sink["commit_timestamp_seconds"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    all_reports = [item for item, _ in read_assessments if item is not None] + reports
    if all_reports:
        add("business_release_held", int(all(item["release_status"] == "HELD" for item in all_reports)))
        counts = Counter(item["verdict"] for item in all_reports)
        for verdict in VERDICTS:
            add("verification_reports", counts[verdict], verdict=verdict)
        for reason, count in sorted(Counter(refusal(item) for item in all_reports
                                           if item["verdict"] != "VERIFIED").items()):
            add("refusals", count, reason=reason)
    if recorded is not None:
        for status in STATES:
            add("replay_attempts", attempts.get(status, 0), status=status)
    add("collection_timestamp_seconds", time())
    headers = [line for name, help_text in METRICS.items() for line in
               (f"# HELP aegis_{name} {help_text}", f"# TYPE aegis_{name} gauge")]
    # Keep metadata plus samples grouped by metric family.
    grouped = []
    for index, name in enumerate(METRICS):
        grouped.extend(headers[index * 2:index * 2 + 2])
        grouped.extend(sample for sample in samples
                       if sample.startswith((f"aegis_{name} ", f"aegis_{name}{{")))
    return "\n".join(grouped) + "\n"


def server(assessments, workspace, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            try:
                body = observe(assessments, workspace).encode("utf-8")
            except (ValueError, TypeError, OSError, KeyError):
                self.send_error(503, "Observation unavailable")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--assessment", action="append", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--port", type=int, default=9467)
    args = parser.parse_args()
    with server(args.assessment, args.workspace, args.port) as endpoint:
        print(f"Metrics at http://127.0.0.1:{args.port}/metrics", flush=True)
        try:
            endpoint.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
