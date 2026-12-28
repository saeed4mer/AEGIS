"""Verify restored Iceberg snapshots against the original independent evidence."""

from dataclasses import asdict
from hashlib import sha256
from time import monotonic
from urllib.parse import urlsplit

from aegis.history import Candidate, Pin, TABLES, evaluate, read_schema
from aegis.history_coverage import examine
from aegis.m2.store import EvidenceError, is_integer, json_bytes
from aegis.models import SnapshotRef
from aegis.reporting import Check, Evaluation, Finding, Report, Verdict


def digest(value):
    return sha256(json_bytes(value)).hexdigest()


def object_key(uri, root):
    """Reject foreign buckets and ambiguous paths before opening any object."""
    if not isinstance(uri, str) or not uri.startswith(root.rstrip("/") + "/"):
        raise ValueError(f"Object is outside recovery location {root}: {uri}")
    parsed = urlsplit(uri)
    if (parsed.scheme != "s3" or parsed.query or parsed.fragment or "%" in uri or "\\" in uri
            or any(part in ("", ".", "..") for part in parsed.path[1:].split("/"))):
        raise ValueError(f"Ambiguous recovery object location: {uri}")
    return parsed.netloc + parsed.path


def snapshot_objects(table, snapshot, warehouse):
    """Walk the metadata, manifest and data references for the exact restored snapshot."""
    location = table.location()
    object_key(location, warehouse)
    metadata = location + "/metadata"
    objects = {table.metadata_location, *(entry.metadata_file for entry in table.metadata.metadata_log),
               snapshot.manifest_list}
    for uri in objects:
        object_key(uri, metadata)
    for manifest in snapshot.manifests(table.io):
        object_key(manifest.manifest_path, metadata)
        objects.add(manifest.manifest_path)
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
            uri = entry.data_file.file_path
            object_key(uri, location + "/data")
            objects.add(uri)
    for stats in (*table.metadata.statistics, *table.metadata.partition_statistics):
        object_key(stats.statistics_path, metadata)
        objects.add(stats.statistics_path)
    return sorted(objects)


def file_digests(table, objects):
    results = {}
    for uri in objects:
        checksum = sha256()
        size = 0
        with table.io.new_input(uri).open() as stream:
            while block := stream.read(1024 * 1024):
                checksum.update(block)
                size += len(block)
        results[uri] = {"bytes": size, "sha256": checksum.hexdigest()}
    return results


def record_fingerprint(rows):
    """Include every field and preserve duplicate counts while ignoring row order."""
    records = [
        json_bytes({name: value.isoformat() if hasattr(value, "isoformat") else value
                    for name, value in row.items()})
        for row in rows.to_pylist()
    ]
    return {"rows": len(records), "sha256": sha256(b"".join(sorted(records))).hexdigest()}


def route_s3(table, endpoint):
    # REST load-table config can override catalog FileIO settings. Use only the configured
    # recovery endpoint and keys, even if a returned table advertises a different route.
    table.io = table.catalog._load_file_io()
    if table.io.properties.get("s3.endpoint") != endpoint:
        raise ValueError("Recovery FileIO is configured for a different endpoint")


def binding(run_id, identity, cut, origin):
    return digest({"recovery_run_id": run_id, "source": asdict(identity), "through": cut, "origin": origin})


def schema_fields(schema):
    return {key: value for key, value in schema.model_dump(mode="json").items() if key != "schema-id"}


def validate_mapping(client, warehouse, endpoint, run_id, store, capture, entry, role):
    origin = entry["origin"]
    pin = Pin(**entry["restore"])
    namespace, cut = entry["namespace"], entry["through"]
    origin_pin = origin["pin"]
    writer = origin_pin["summary"]
    if (origin["identity"] != asdict(store.identity) or not is_integer(origin["through"], 1)
            or origin["through"] > cut or origin_pin["table"].split(".")[-1] != TABLES[role]
            or writer.get("engine-name") != "flink"
            or not all(writer.get(key) for key in ("flink.job-id", "flink.operator-id", "flink.max-committed-checkpoint-id"))
            or writer.get("aegis.writer.group") != capture.get("group")
            or origin["topic_prefix"] != capture.get("topic_prefix")):
        raise ValueError("Origin does not match the retained Flink writer and closed Kafka capture")
    if (pin.table != f"{namespace}.{TABLES[role]}" or pin.table_uuid == origin_pin["table_uuid"]
            or pin.location == origin_pin["location"]
            or pin.summary.get("aegis.restore.binding") != binding(run_id, store.identity, cut, origin)):
        raise ValueError("Restore pin does not bind to the original snapshot and recovery run")
    object_key(pin.location, warehouse)
    table = client.load_table(pin.table)
    route_s3(table, endpoint)
    snapshot = table.snapshot_by_id(int(pin.snapshot_id))
    if (table.location() != pin.location or str(table.metadata.table_uuid) != pin.table_uuid
            or table.metadata_location != pin.metadata_location or snapshot is None
            or snapshot.schema_id != pin.schema_id or snapshot.summary.model_dump() != pin.summary):
        raise ValueError("Recovery catalog does not match the sealed restore pin")
    read_schema(table, snapshot, role)
    schema = schema_fields(table.schemas()[snapshot.schema_id])
    if schema != entry["restore_schema"] or schema != origin["schema"]:
        raise ValueError("Restored schema does not match the origin schema")
    objects = snapshot_objects(table, snapshot, warehouse)
    if (list(entry["files"]) != objects or file_digests(table, objects) != entry["files"]
            or record_fingerprint(table.scan(snapshot_id=snapshot.snapshot_id).to_arrow()) != entry["records"]):
        raise ValueError("Restored objects or rows differ from the captured copy")
    return pin, table


class RecoveryCatalog:
    """Limit the M4 verifier's table reads to the already inspected recovery tables."""

    def __init__(self, tables):
        self.tables = tables

    def load_table(self, identifier):
        return self.tables[identifier]


def evaluate_restored(client, warehouse, endpoint, run_id, store, capture, candidate):
    pins, tables, findings, refs = {}, {}, [], {}
    cut = candidate["through"]
    for role in TABLES:
        try:
            entry = candidate["tables"][role]
            if entry["through"] != cut or entry["namespace"] != candidate["namespace"]:
                raise ValueError("Restore mapping has a different candidate cut or namespace")
            pin = entry["restore"]
            refs[role] = SnapshotRef(pin["table"], cut, int(pin["snapshot_id"]))
            pins[role], tables[pin["table"]] = validate_mapping(
                client, warehouse, endpoint, run_id, store, capture, entry, role)
        except Exception as defect:
            findings.append(Finding("restored_snapshot_unverifiable", role, details={"error": str(defect)}))
    if findings:
        return Evaluation(cut, refs, Verdict.UNVERIFIABLE, "NOT_COMPARED", [
            Check.assessed("restore_provenance_and_objects", findings)]), None
    result, projection = evaluate(RecoveryCatalog(tables), warehouse, candidate["namespace"], store, capture,
                                  Candidate(cut, pins))
    result.checks.insert(0, Check.assessed("restore_provenance_and_objects", []))
    return result, projection


def available_evidence(store):
    try:
        return store.prefix(), None
    except (EvidenceError, OSError, ValueError) as defect:
        # M2 ranges are atomic. Validate the end of each published range until the first failure.
        frontier = None
        for path in sorted(store.root.glob("manifest-*.json")):
            try:
                frontier = store.prefix(through=int(path.stem.rsplit("-", 1)[1]))
            except (EvidenceError, OSError, ValueError):
                break
        return frontier, str(defect)


def advise(store, capture, source_head, selected, evidence_through):
    selected_cut = selected.version if selected else None
    audit_retained = (source_head is not None and evidence_through is not None and evidence_through >= source_head)
    capture_retained = (source_head is not None and capture.get("input_closed") is True
                        and is_integer(capture.get("input_through"), source_head))
    complete_inputs = audit_retained and capture_retained and not any(examine(capture, store, source_head))
    known_range = None
    if selected_cut is not None and source_head is not None and selected_cut < source_head:
        known_range = {"first": selected_cut + 1, "last": source_head}
    return {
        "selected_cut": selected_cut,
        "source_head": source_head,
        "committed_range_outside_selected_prefix": known_range,
        "unknown_recovery_tail": {"after": max(selected_cut or 0, evidence_through or 0)}
        if source_head is None else None,
        "validated_audit_retained_through_source_head": audit_retained,
        "sealed_kafka_capture_retained_through_source_head": capture_retained,
        "usable_audit_and_kafka_inputs_through_source_head": complete_inputs,
        "audit_and_kafka_inputs_status": ("RETAINED" if complete_inputs else
                                          "SOURCE_HEAD_UNKNOWN" if source_head is None else "INSUFFICIENT"),
        "transaction_replay_executed": False,
    }


def assess(run_id, scenario, candidates, assess_one, store, capture, source_head, isolation,
           *, max_candidates=None, elapsed=0):
    started = monotonic()
    available = sorted(candidates, key=lambda candidate: candidate["through"], reverse=True)
    evaluations, selected, projection = [], None, None
    note = None
    try:
        if isolation.get("passed") is not True:
            raise RuntimeError("Primary isolation checks failed")
        if source_head is not None and not is_integer(source_head, 1):
            raise ValueError("Invalid source-head attestation")
        for candidate in available:
            if max_candidates is not None and len(evaluations) >= max_candidates:
                raise TimeoutError("Candidate evaluation limit reached")
            evaluation, rows = assess_one(candidate)
            evaluations.append(evaluation)
            if evaluation.verdict == Verdict.VERIFIED:
                selected, projection = evaluation, rows
                break
    except (Exception, KeyboardInterrupt) as defect:
        note = str(defect) or type(defect).__name__
    verdict = Verdict.VERIFIED if selected else Verdict.UNVERIFIABLE
    if note:
        verdict = Verdict.SEARCH_INCOMPLETE
    elif not selected and any(item.verdict == Verdict.INVALID for item in evaluations):
        verdict = Verdict.INVALID
    evidence, evidence_error = available_evidence(store)
    frontier = evidence.head if evidence else None
    replay = advise(store, capture, source_head, selected, frontier)
    recommendation = "Hold release and investigate the rejected candidates or missing proof."
    if selected:
        recommendation = f"Hold release and review the independently verified prefix through cut {selected.version}."
        if replay["committed_range_outside_selected_prefix"]:
            recommendation += " Review the committed range beyond the selected cut and the retained replay inputs."
    if note:
        recommendation = "Hold release and complete the interrupted candidate search."
    report = Report(scenario, verdict, {"available_candidates": available}, evaluations,
                    evaluations[0] if evaluations else None, selected, monotonic() - started,
                    recommendation, note).to_dict()
    missing, affected = [], []
    invoices = {row["seq"]: row["invoice_id"] for row in evidence.records} if evidence else {}
    for evaluation in evaluations:
        for check in evaluation.checks:
            for finding in check.findings:
                sequences = finding.details.get("affected_sequences", [])
                if is_integer(finding.details.get("seq"), 1):
                    sequences = [finding.details["seq"], *sequences]
                if sequences or finding.invoice_id is not None:
                    invoice_ids = {invoices[seq] for seq in sequences if seq in invoices}
                    if finding.invoice_id is not None:
                        invoice_ids.add(finding.invoice_id)
                    item = {"cut": evaluation.version, "sequences": sequences, "invoice_ids": sorted(invoice_ids),
                            "table": finding.table, "finding": finding.code}
                    affected.append(item)
                    if finding.code == "missing_history_row":
                        missing.append(item)
    report.update({
        "recovery_run_id": run_id, "source_run": asdict(store.identity), "primary_outage": isolation,
        "independent_evidence": {"validated_through": frontier, "validation_error": evidence_error,
                                 "input_through": capture.get("input_through"),
                                 "input_fences": {channel: {key: value for key, value in window.items()
                                                            if key != "records"}
                                                  for channel, window in capture.get("channels", {}).items()}},
        "selected_cut": replay["selected_cut"], "known_missing_committed_transactions": missing,
        "affected_transactions_and_invoices": affected, "unknown_recovery_tail": replay["unknown_recovery_tail"],
        "latest_invoice_projection": projection, "repair_advice": replay,
        "recovery_seconds": elapsed + monotonic() - started,
    })
    return report
