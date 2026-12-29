"""Inventory exact Iceberg revisions and verify a complete source prefix against M2."""

from dataclasses import asdict, dataclass
from datetime import datetime
from time import monotonic

import pyarrow as pa
from pyiceberg.expressions import And, EqualTo, LessThanOrEqual
from pyiceberg.types import NestedField, StringType

from aegis.history_coverage import examine
from aegis.lakehouse_schema import HISTORY_SCHEMAS
from aegis.m2.store import EvidenceError, SOURCE_KIND, is_integer
from aegis.models import SnapshotRef
from aegis.reporting import Check, Evaluation, Finding, Report, Verdict
from aegis.validation import validate_records

TABLES = {"headers": "invoice_header_history", "lines": "invoice_line_history", "tax": "invoice_tax_history"}
AMOUNTS = {"headers": "gross_fils", "lines": "net_fils", "tax": "tax_fils"}
PURCHASE_REFERENCE = NestedField(11, "purchase_reference", StringType(), required=False)
EVIDENCE_FIELDS = ("source_id", "run_id", "seq", "invoice_id", "revision_id", "line",
                   "gross_fils", "net_fils", "tax_fils")


@dataclass(frozen=True)
class Pin:
    table: str
    table_uuid: str
    location: str
    snapshot_id: str
    schema_id: int
    metadata_location: str
    summary: dict
    observed_sequences: tuple[int, ...]
    data_files: tuple[str, ...]


@dataclass(frozen=True)
class Candidate:
    through: int
    pins: dict[str, Pin]


def read_schema(table, snapshot, role):
    expected = HISTORY_SCHEMAS[TABLES[role]]
    version = table.properties.get("aegis.history.contract-version")
    if (version not in ("1", "2") or table.metadata.format_version != 2
            or version == "2" and role != "headers"):
        raise ValueError("Unsupported table contract version")
    actual = table.schemas().get(snapshot.schema_id)
    if actual is None or set(actual.identifier_field_ids) != set(expected.identifier_field_ids):
        raise ValueError("Unknown snapshot schema or row identity")
    expected_fields = tuple(expected.columns)
    actual_fields = tuple(actual.columns)
    if actual_fields == expected_fields:
        return 1
    if role == "headers" and version == "2" and actual_fields == (*expected_fields, PURCHASE_REFERENCE):
        return 2
    raise ValueError("Unsupported snapshot fields, field IDs or monetary types")


def source_filter(identity, through):
    return And(EqualTo("source_id", identity.source_id), EqualTo("run_id", identity.run_id),
               LessThanOrEqual("seq", through))


def make_pin(table, role, identity, through, *, snapshot_id=None):
    snapshot = table.current_snapshot() if snapshot_id is None else table.snapshot_by_id(snapshot_id)
    if snapshot is None or snapshot.schema_id is None:
        raise ValueError(f"Missing identifiable snapshot on {table.name()}")
    scan = table.scan(snapshot_id=snapshot.snapshot_id, row_filter=source_filter(identity, through),
                      selected_fields=("seq",))
    seqs = tuple(sorted(set(scan.to_arrow().column("seq").to_pylist())))
    files = tuple(sorted(task.file.file_path for task in table.scan(snapshot_id=snapshot.snapshot_id).plan_files()))
    return Pin(".".join(table.name()[-2:]), str(table.metadata.table_uuid), table.location(),
               str(snapshot.snapshot_id), snapshot.schema_id, table.metadata_location,
               snapshot.summary.model_dump() if snapshot.summary else {}, seqs, files)


def inventory_candidate(catalog, namespace, identity, through, snapshots=None):
    return Candidate(through, {
        role: make_pin(catalog.load_table((namespace, name)), role, identity, through,
                       snapshot_id=None if snapshots is None else int(snapshots[role]))
        for role, name in TABLES.items()
    })


def expected_history(records):
    expected = {role: {} for role in TABLES}
    revision = {}
    for row in records:
        seq = row["seq"]
        revision[seq] = (row["invoice_id"], row["revision_id"])
        expected["headers"][(seq,)] = row["gross"]
        expected["tax"][(seq,)] = row["tax"]
        expected["lines"].update({(seq, line): amount for line, amount in enumerate(row["line_nets"], 1)})
    return revision, expected


def pinned_rows(catalog, warehouse, namespace, role, pin, identity, through):
    if pin.table != f"{namespace}.{TABLES[role]}" or not pin.location.startswith(warehouse.rstrip("/") + "/"):
        raise ValueError("Pinned table identifier is outside this history inventory")
    sid = int(pin.snapshot_id)
    if str(sid) != pin.snapshot_id or not is_integer(sid, 1):
        raise ValueError("Invalid physical snapshot ID")
    table = catalog.load_table(pin.table)
    if str(table.metadata.table_uuid) != pin.table_uuid or table.location() != pin.location:
        raise ValueError("Catalog resolved a different table UUID or location")
    snapshot = table.snapshot_by_id(sid)
    if snapshot is None or type(pin.schema_id) is not int or snapshot.schema_id != pin.schema_id:
        raise ValueError("Pinned snapshot ID or schema ID is absent")
    if (snapshot.summary.model_dump() if snapshot.summary else {}) != pin.summary:
        raise ValueError("Pinned snapshot provenance differs from inventory")
    if (not pin.metadata_location.startswith(pin.location.rstrip("/") + "/metadata/")
            or not table.io.new_input(pin.metadata_location).exists()):
        raise ValueError("Metadata object recorded at inventory capture is absent")
    version = read_schema(table, snapshot, role)
    scan = table.scan(snapshot_id=sid, row_filter=source_filter(identity, through))
    rows = scan.to_arrow().to_pylist()
    files = tuple(sorted(task.file.file_path for task in table.scan(snapshot_id=sid).plan_files()))
    if tuple(pin.data_files) != files or tuple(pin.observed_sequences) != tuple(sorted({row["seq"] for row in rows})):
        raise ValueError("Pinned file inventory or sequence coverage differs from inventory")
    return rows, version


def compare_rows(role, rows, version, identity, baseline_cut, revision, expected):
    findings = []
    seen = set()
    for row in rows:
        seq = row["seq"]
        line = row.get("line")
        key = (seq, line) if role == "lines" else (seq,)
        details = {"seq": seq, "key": key}
        invoice_id = row["invoice_id"]
        if key in seen:
            findings.append(Finding("duplicate_physical_row", role, invoice_id, line, details))
        seen.add(key)
        if key not in expected:
            findings.append(Finding("unexpected_history_row", role, invoice_id, line, details))
            continue
        if (row["source_id"] != identity.source_id or row["run_id"] != identity.run_id
                or (invoice_id, row["revision_id"]) != revision[seq]):
            findings.append(Finding("history_identity_mismatch", role, invoice_id, line, details))
        if row[AMOUNTS[role]] != expected[key] or not is_integer(row[AMOUNTS[role]]):
            findings.append(Finding("history_amount_mismatch", role, invoice_id, line, {
                **details, "expected": expected[key], "actual": row[AMOUNTS[role]],
            }))
        if (row["input_kind"] != ("baseline" if seq <= baseline_cut else "live")
                or row["contract_version"] not in range(1, version + 1)):
            findings.append(Finding("history_row_contract", role, invoice_id, line, details))
        if role == "headers":
            timestamp = row["occurred_at"]
            if (row["currency"] != "AED" or not isinstance(timestamp, datetime) or timestamp.utcoffset() is None
                    or (row["contract_version"] == 1 and row.get("purchase_reference") is not None)):
                findings.append(Finding("history_header_contract", role, invoice_id, details=details))
    for key in sorted(expected.keys() - seen):
        findings.append(Finding("missing_history_row", role, revision[key[0]][0], key[1] if len(key) > 1 else None,
                                {"seq": key[0], "key": key}))
    return findings


def latest_invoice_rows(history):
    latest = {}
    for header in history["headers"]:
        invoice_id = header["invoice_id"]
        latest[invoice_id] = max(latest.get(invoice_id, 0), header["seq"])
    result = {}
    for role, amount in AMOUNTS.items():
        fields = ["id"] + (["line"] if role == "lines" else []) + [amount.removesuffix("_fils")]
        records = []
        for row in history[role]:
            if latest.get(row["invoice_id"]) == row["seq"]:
                values = ([row["invoice_id"]] + ([row["line"]] if role == "lines" else []) + [row[amount]])
                records.append(dict(zip(fields, values, strict=True)))
        result[role] = sorted(records, key=lambda row: (row["id"], row.get("line", 0)))
    return result


def search_verdict(evaluations, selected, interrupted=False):
    if interrupted:
        return Verdict.SEARCH_INCOMPLETE
    if selected:
        return Verdict.VERIFIED
    if evaluations and all(item.verdict == Verdict.INVALID for item in evaluations):
        return Verdict.INVALID
    return Verdict.UNVERIFIABLE


def verify(catalog, warehouse, namespace, store, capture, candidates, *, catalog_uri):
    started = monotonic()
    capture = capture if isinstance(capture, dict) else {}
    windows = capture.get("channels")
    windows = windows if isinstance(windows, dict) else {}
    inventory = {
        "source_run": asdict(store.identity), "warehouse": warehouse, "catalog": catalog_uri, "namespace": namespace,
        "baseline_cut": capture.get("baseline_cut"), "baseline_end": capture.get("baseline_end"),
        "input_through": capture.get("input_through"), "input_group": capture.get("group"),
        "input_fences": {channel: {key: value for key, value in window.items() if key != "records"}
                         for channel, window in windows.items() if isinstance(window, dict)},
        "evidence_fields": EVIDENCE_FIELDS, "contract_only_fields": ("currency", "occurred_at", "input_kind",
            "contract_version"), "fields_outside_evidence": ("purchase_reference",),
        "recovery_candidates": [asdict(candidate) for candidate in candidates],
    }
    evaluations, selected, projection = [], None, None
    note = None
    try:
        for candidate in sorted(candidates, key=lambda item: item.through, reverse=True):
            evaluation, rows = evaluate(catalog, warehouse, namespace, store, capture, candidate)
            evaluations.append(evaluation)
            if evaluation.verdict == Verdict.VERIFIED:
                selected, projection = evaluation, rows
                break
    except KeyboardInterrupt:
        selected, projection = None, None
        note = "Candidate search interrupted."
    verdict = search_verdict(evaluations, selected, interrupted=note is not None)
    report = Report("iceberg-history", verdict, inventory, evaluations, evaluations[0] if evaluations else None,
                    selected, monotonic() - started, "Review the verified cut before release." if selected else
                    "Hold release until the history and its evidence can be verified.", note)
    result = report.to_dict()
    result["latest_invoice_projection"] = projection
    return result


def evaluate(catalog, warehouse, namespace, store, capture, candidate):
    cut = candidate.through
    refs = {role: SnapshotRef(pin.table, cut, int(pin.snapshot_id)) for role, pin in candidate.pins.items()
            if isinstance(pin.snapshot_id, str) and pin.snapshot_id.isascii() and pin.snapshot_id.isdecimal()
            and len(pin.snapshot_id) <= 19}
    try:
        if not is_integer(cut, 1):
            raise ValueError("Recovery cut must be a positive source sequence")
        evidence = store.prefix(through=cut)
        revision, expected = expected_history(evidence.records[:cut])
    except (EvidenceError, OSError, ValueError) as defect:
        return Evaluation(cut, refs, Verdict.UNVERIFIABLE, "UNAVAILABLE", [Check.assessed("independent_evidence", [
            Finding("history_evidence_unavailable", details={"error": str(defect)})])], SOURCE_KIND), None

    boundary, transport, conflicts = examine(capture, store, cut)
    findings, read_errors, rows = [], [], {}
    for role in TABLES:
        try:
            pin = candidate.pins[role]
            if pin.summary.get("engine-name") == "flink" and pin.summary.get("aegis.writer.group") != capture.get("group"):
                raise ValueError("Flink snapshot group disagrees with the closed Kafka capture")
            rows[role], schema_version = pinned_rows(catalog, warehouse, namespace, role,
                                                    pin, store.identity, cut)
            findings.extend(compare_rows(role, rows[role], schema_version, store.identity,
                                         capture.get("baseline_cut") or 0, revision, expected[role]))
        except Exception as defect:
            read_errors.append(Finding("history_snapshot_unverifiable", role, details={"error": str(defect)}))
    checks = [Check.assessed("input_coverage", boundary), Check.assessed("input_evidence", transport),
              Check.assessed("conflict_coverage", conflicts), Check.assessed("physical_snapshots", read_errors),
              Check.assessed("complete_revision_history", findings)]
    if boundary or read_errors or any(issue.code == "unresolved_conflict_uncertain_scope" for issue in conflicts):
        return Evaluation(cut, refs, Verdict.UNVERIFIABLE, "AVAILABLE", checks, SOURCE_KIND), None
    if findings or transport or conflicts:
        return Evaluation(cut, refs, Verdict.INVALID, "AVAILABLE", checks, SOURCE_KIND), None
    projection = latest_invoice_rows(rows)
    _, projection_checks = validate_records({role: pa.Table.from_pylist(records) for role, records in projection.items()})
    checks.extend(projection_checks)
    valid = all(check.status == "PASS" for check in checks)
    return Evaluation(cut, refs, Verdict.VERIFIED if valid else Verdict.INVALID, "COMPARED", checks, SOURCE_KIND), (
        projection if valid else None)
