"""Validate immutable audit ranges and project an expected view at a commit cut."""

from dataclasses import asdict, dataclass
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import UUID

import pyarrow as pa

from ..models import Evidence, FIELDS


SCHEMA_VERSION = 1
SOURCE_KIND = "postgresql:aegis_m2:audit.outbox"
MAX_INT = 2**63 - 1
MANIFEST_NAME = re.compile(r"manifest-(\d{19})-(\d{19})\.json", re.ASCII)
RECORD_FIELDS = {"seq", "request_id", "revision_id", "invoice_id", "gross", "line_nets", "tax", "schema_version", "recorded_at"}
MANIFEST_FIELDS = {"schema_version", "identity", "source_kind", "first_seq", "last_seq", "row_counts",
                   "file", "sha256", "exported_at"}


class EvidenceError(ValueError):
    """An evidence range is missing or failed validation."""


def is_integer(value, minimum=0):
    return type(value) is int and minimum <= value <= MAX_INT


def is_uuid(value):
    return isinstance(value, str) and str(UUID(value)) == value


@dataclass(frozen=True)
class Identity:
    source_id: str
    run_id: str

    def __post_init__(self):
        if not is_uuid(self.source_id) or not is_uuid(self.run_id):
            raise ValueError("Expected canonical source and run UUIDs")


@dataclass
class Prefix:
    head: int | None
    records: list


def json_bytes(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def parse_json(data):
    parsed = json.loads(data)
    if json_bytes(parsed) != data:
        raise EvidenceError("Evidence JSON does not use the canonical encoding")
    return parsed


def manifest_name(first, last):
    return f"manifest-{first:019d}-{last:019d}.json"


def data_name(first, last, digest):
    return f"outbox-{first:019d}-{last:019d}-{digest}.jsonl"


def row_counts(records):
    return {"transactions": len(records), "headers": len(records),
            "lines": sum(len(row["line_nets"]) for row in records), "tax": len(records)}


def has_timezone(value):
    return isinstance(value, str) and datetime.fromisoformat(value).utcoffset() is not None


def validate_records(records, first, last):
    if len(records) != last - first + 1:
        raise EvidenceError(f"Missing or duplicate committed sequences in {first}..{last}")
    for seq, row in enumerate(records, first):
        try:
            valid = (isinstance(row, dict) and row.keys() == RECORD_FIELDS
                     and is_integer(row["seq"], 1) and row["seq"] == seq
                     and type(row["schema_version"]) is int and row["schema_version"] == SCHEMA_VERSION
                     and is_uuid(row["request_id"]) and is_uuid(row["revision_id"])
                     and is_integer(row["invoice_id"], 1) and is_integer(row["gross"])
                     and is_integer(row["tax"]) and isinstance(row["line_nets"], list)
                     and len(row["line_nets"]) > 0 and all(is_integer(net) for net in row["line_nets"])
                     and has_timezone(row["recorded_at"]))
        except ValueError:
            valid = False
        if not valid:
            raise EvidenceError(f"Invalid or missing outbox record at sequence {seq}")
        net = sum(row["line_nets"])
        if net + row["tax"] != row["gross"] or net != row["tax"] * 20:
            raise EvidenceError(f"Invalid synthetic amounts at sequence {seq}")


def check_unique_identities(records):
    for field in ("revision_id", "request_id"):
        if len({record[field] for record in records}) != len(records):
            raise EvidenceError(f"Duplicate {field} in committed history")


def arrow_tables(rows):
    return {role: pa.Table.from_pylist(rows[role], schema=pa.schema([(name, pa.int64()) for name in fields]))
            for role, fields in FIELDS.items()}


class EvidenceStore:
    def __init__(self, root, identity):
        self.root = Path(root)
        self.identity = identity

    def _batch(self, path, first, last):
        try:
            manifest = parse_json(path.read_bytes())
            if not isinstance(manifest, dict) or manifest.keys() != MANIFEST_FIELDS:
                raise EvidenceError("Manifest fields do not match the declared schema")
            digest = manifest["sha256"]
            filename = data_name(first, last, digest)
            if (not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                    or type(manifest["schema_version"]) is not int or manifest["schema_version"] != SCHEMA_VERSION
                    or manifest["source_kind"] != SOURCE_KIND
                    or manifest["identity"] != asdict(self.identity)
                    or type(manifest["first_seq"]) is not int or manifest["first_seq"] != first
                    or type(manifest["last_seq"]) is not int or manifest["last_seq"] != last
                    or not has_timezone(manifest["exported_at"]) or manifest["file"] != filename):
                raise EvidenceError("Manifest schema, provenance, range or file identity mismatch")
            payload = (self.root / filename).read_bytes()
            if sha256(payload).hexdigest() != digest:
                raise EvidenceError("Evidence checksum mismatch")
            records = [parse_json(line) for line in payload.splitlines(keepends=True)]
            validate_records(records, first, last)
            if json_bytes(manifest["row_counts"]) != json_bytes(row_counts(records)):
                raise EvidenceError("Manifest row counts do not match the evidence")
            return records
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise EvidenceError(f"{path.name}: {exc}") from exc

    def prefix(self, through=None):
        """Validate all published ranges through a cut, or the whole store for export."""
        if through is not None and not is_integer(through):
            raise ValueError("Expected a nonnegative integer cut")
        head = None
        records = []
        try:
            manifests = sorted(self.root.glob("manifest-*.json"))
        except OSError as exc:
            raise EvidenceError(f"Cannot list evidence store: {exc}") from exc
        for path in manifests:
            match = MANIFEST_NAME.fullmatch(path.name)
            if not match:
                raise EvidenceError(f"Invalid manifest name: {path.name}")
            first, last = map(int, match.groups())
            empty = (first, last) == (1, 0)
            if through is not None and first > through and not empty:
                continue
            if not is_integer(first, 1) or not is_integer(last) or (last < first and not empty):
                raise EvidenceError(f"Invalid evidence range {first}..{last}")
            expected = (head or 0) + 1
            if first != expected:
                problem = "Conflicting evidence ranges" if first < expected else "Missing sequence range"
                raise EvidenceError(f"{problem}: expected {expected}, found {first}..{last}")
            records.extend(self._batch(path, first, last))
            head = last
        if through is not None and (head is None or head < through):
            frontier = "none" if head is None else str(head)
            raise EvidenceError(f"Missing evidence for cut {through}. Validated frontier: {frontier}")
        check_unique_identities(records)
        return Prefix(head, records)

    def expected(self, cut):
        prefix = self.prefix(through=cut)
        latest = {row["invoice_id"]: row for row in prefix.records[:cut]}
        rows = {role: [] for role in FIELDS}
        for invoice_id, row in sorted(latest.items()):
            rows["headers"].append({"id": invoice_id, "gross": row["gross"]})
            rows["lines"].extend({"id": invoice_id, "line": line, "net": net}
                                 for line, net in enumerate(row["line_nets"], 1))
            rows["tax"].append({"id": invoice_id, "tax": row["tax"]})
        source = f"{SOURCE_KIND} source={self.identity.source_id} run={self.identity.run_id} through={cut}"
        return Evidence(source, arrow_tables(rows), complete=True)
