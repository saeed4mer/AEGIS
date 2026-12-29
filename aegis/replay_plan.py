"""Build a sealed recovery plan from a verified cut and retained Kafka revisions."""

from dataclasses import asdict, dataclass
from datetime import datetime
import re

from aegis.history import TABLES
from aegis.history_coverage import examine
from aegis.m2.store import SCHEMA_VERSION, is_integer, is_uuid
from aegis.recovery import digest


LIVE_FIELDS = {
    "id", "channel", "source_id", "run_id", "seq", "invoice_id", "revision_id", "gross",
    "line_nets", "tax", "currency", "occurred_at", "xid", "begin_lsn", "commit_lsn", "event_count",
}
CONTRACT = {"plan": 1, "history_writer": 1, "kafka_capture": 1, "m3_revision": 1,
            "independent_audit": SCHEMA_VERSION}
UTC_INSTANT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z")


def live_rows(body, identity):
    """Validate the M4 live input contract before projecting a version 1 history revision."""
    seq = body["seq"]
    if (body.keys() != LIVE_FIELDS or body["channel"] != "revisions"
            or body["source_id"] != identity.source_id or body["run_id"] != identity.run_id
            or not is_integer(seq, 1) or body["id"] != f"{identity.source_id}/{identity.run_id}/{seq}"
            or not is_uuid(body["revision_id"]) or not is_integer(body["invoice_id"], 1)
            or not is_integer(body["xid"], 1) or body["xid"] > 0xffffffff
            or not is_integer(body["begin_lsn"], 1) or not is_integer(body["commit_lsn"], body["begin_lsn"] + 1)
            or body["currency"] != "AED"):
        raise ValueError(f"Unsupported live revision identity or source provenance at sequence {seq}")
    lines, tax, gross = body["line_nets"], body["tax"], body["gross"]
    if (not isinstance(lines, list) or not lines or not all(map(is_integer, lines))
            or not is_integer(tax) or not is_integer(gross) or sum(lines) != 20 * tax or gross != 21 * tax
            or not is_integer(body["event_count"]) or body["event_count"] != len(lines) + 2):
        raise ValueError(f"Invalid complete revision amounts or event count at sequence {seq}")
    stamp = body["occurred_at"]
    if not isinstance(stamp, str) or not UTC_INSTANT.fullmatch(stamp):
        raise ValueError(f"Unsupported timestamp at sequence {seq}")
    occurred = datetime.fromisoformat(stamp)
    common = {key: body[key] for key in ("source_id", "run_id", "seq", "invoice_id", "revision_id")}
    common.update(input_kind="live", contract_version=1)
    return {"headers": [{**common, "gross_fils": gross, "currency": "AED", "occurred_at": occurred}],
            "lines": [{**common, "line": line, "net_fils": net} for line, net in enumerate(lines, 1)],
            "tax": [{**common, "tax_fils": tax}]}


def retained_revisions(capture, identity, through):
    """Keep real Kafka offsets, accept identical redeliveries and enforce first-seen source order."""
    window = capture["channels"]["revisions"]
    revisions = {}
    lsn = 0
    for entry in window["records"]:
        body = entry["body"]
        if body["seq"] > through:
            continue
        live_rows(body, identity)
        seq = body["seq"]
        if seq in revisions:
            if revisions[seq]["body"] != body:
                raise ValueError(f"Conflicting retained payload for stable revision at sequence {seq}")
            revisions[seq]["offsets"].append(entry["offset"])
            continue
        if (seq != capture["baseline_cut"] + len(revisions) + 1 or body["begin_lsn"] < lsn):
            raise ValueError(f"Retained revisions are out of source order at sequence {seq}")
        lsn = body["commit_lsn"]
        revisions[seq] = {"body": body, "topic": window["topic"], "partition": window["partition"],
                          "offsets": [entry["offset"]]}
    if capture["baseline_cut"] + len(revisions) != through:
        raise ValueError("Retained streaming revisions do not cover the target cut")
    return revisions


@dataclass(frozen=True)
class VerifiedStart:
    candidate: dict
    evaluation: dict
    projection: dict

    def validate(self, assessment, source):
        cut = self.candidate["through"]
        refs = {role: {"version": cut, "table": entry["restore"]["table"],
                       "snapshot_id": entry["restore"]["snapshot_id"]}
                for role, entry in self.candidate["tables"].items()}
        # The M4 references omit UUIDs and schemas. Compare the complete restore mappings too.
        matching = [item for item in source["candidates"] if item["through"] == cut]
        inventory = sorted(source["candidates"], key=lambda item: item["through"], reverse=True)
        if (not is_integer(cut, 1) or set(refs) != set(TABLES)
                or digest(matching) != digest([self.candidate])
                or digest(inventory) != digest(assessment["inventory"]["available_candidates"])
                or self.evaluation["verdict"] != "VERIFIED" or self.evaluation["version"] != cut
                or digest(refs) != digest(self.evaluation["snapshots"])
                or digest(self.evaluation) != digest(assessment["selected"])
                or self.projection is None or digest(self.projection) != digest(assessment["latest_invoice_projection"])
                or digest(assessment["selected_cut"]) != digest(cut)):
            raise ValueError("The starting assessment differs from the winning candidate")


def build_plan(*, source, assessment, winner, capture, store, evidence_refs, destination, scenario):
    winner.validate(assessment, source)
    starting = winner.candidate
    cut, head = starting["through"], source["source_head"]
    identity = asdict(store.identity)
    if (assessment["verdict"] != "VERIFIED" or assessment["selected_cut"] != cut
            or assessment["source_run"] != identity or source["source_run"] != identity
            or assessment["recovery_run_id"] != source["recovery_run_id"]):
        raise ValueError("The starting assessment does not match the verified source and cut")
    if head is not None and not is_integer(head, cut):
        raise ValueError("The source head is inconsistent with the verified cut")
    conflicts, problems, transactions = [], [], []
    audit = {"validated_through": None, "references": evidence_refs}
    if head is None:
        problems.append("Source head is unknown")
    else:
        try:
            evidence = store.prefix(through=head)
            audit.update(validated_through=evidence.head, prefix_sha256=digest(evidence.records[:head]))
            boundary, transport, conflict_findings = examine(capture, store, head)
            conflicts = [asdict(finding) for finding in conflict_findings]
            problems.extend(asdict(finding) for finding in (*boundary, *transport))
            if not problems and not conflicts:
                if cut < capture["baseline_cut"]:
                    raise ValueError("Replay would require snapshot records beyond the verified cut")
                for seq, retained in retained_revisions(capture, store.identity, head).items():
                    if seq <= cut:
                        continue
                    body = retained["body"]
                    rows = live_rows(body, store.identity)
                    transactions.append({"seq": seq, "id": body["id"], "revision_id": body["revision_id"],
                                         "invoice_id": body["invoice_id"], "payload_sha256": digest(body),
                                         "record_identities": {role: [[body["id"], row.get("line")] for row in rows[role]]
                                                               for role in TABLES}, **retained})
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as defect:
            problems.append(str(defect))
    plan = {"contracts": CONTRACT, "status": "REFUSED" if problems or conflicts else "EXECUTABLE",
            "source_run": identity, "recovery_run_id": source["recovery_run_id"], "scenario": scenario,
            "starting_cut": cut, "starting_snapshots": {role: starting["tables"][role]["restore"] for role in TABLES},
            "starting_schema": {role: starting["tables"][role]["restore_schema"] for role in TABLES},
            "target_cut": head, "replay_interval": {"first": cut + 1, "last": head} if head and head > cut else None,
            "transactions": transactions, "independent_evidence": audit, "outstanding_conflicts": conflicts,
            "refusal_reasons": problems, "provenance": {"bundle_sha256": digest(source),
                "starting_assessment": digest(winner.evaluation), "capture_sha256": digest(capture),
                "source_head_basis": source["source_head_basis"], "writer": "aegis.m6.pyiceberg.v1"},
            "destination": destination}
    plan_id = digest(plan)
    plan["destination"] = {**destination, "namespace": f"m6_{plan_id[:32]}"}
    plan["plan_id"] = plan_id
    return {**plan, "sha256": digest(plan)}
