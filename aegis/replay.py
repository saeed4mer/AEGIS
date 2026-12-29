"""Resume isolated Iceberg appends by reconciling physical writes with a sealed plan."""

from collections import Counter
from dataclasses import asdict, dataclass
from time import monotonic

import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io.pyarrow import schema_to_pyarrow

from aegis.history import Candidate, TABLES, evaluate, make_pin, read_schema
from aegis.lakehouse_schema import HISTORY_PROPERTIES
from aegis.recovery import (RecoveryCatalog, digest, object_key, record_fingerprint, route_s3, schema_fields,
                            snapshot_objects)
from aegis.replay_plan import live_rows
from aegis.reporting import Check, Finding, Verdict


WRITER = "aegis.m6.pyiceberg.v1"
PLAN_PROPERTY = "aegis.replay.plan"
UNIT_PROPERTY = "aegis.replay.unit"
WRITER_PROPERTY = "aegis.replay.writer"


@dataclass(frozen=True)
class Unit:
    seq: int
    revision_id: str | None
    payload_sha256: str
    rows: dict


def content(rows, schemas):
    revisions = Counter(row["invoice_id"] for row in rows["headers"])
    return {"records": {role: record_fingerprint(pa.Table.from_pylist(rows[role], schema=schema_to_pyarrow(schema)))
                        for role, schema in schemas.items()},
            "invoice_revision_counts": {str(invoice): count for invoice, count in sorted(revisions.items())}}


class Replay:
    def __init__(self, client, endpoint, plan, start, schemas, store, capture):
        self.client, self.endpoint = client, endpoint
        self.plan, self.schemas, self.store, self.capture = plan, schemas, store, capture
        self.warehouse, self.namespace = (plan["destination"][key] for key in ("warehouse", "namespace"))
        self.units = [Unit(plan["starting_cut"], None, digest(content(start, schemas)), start)]
        self.units.extend(Unit(item["seq"], item["revision_id"], item["payload_sha256"],
                               live_rows(item["body"], store.identity)) for item in plan["transactions"])
        self.table_properties = {**HISTORY_PROPERTIES, PLAN_PROPERTY: plan["sha256"], WRITER_PROPERTY: WRITER}

    def bind(self, unit):
        return digest({"plan": self.plan["sha256"], "seq": unit.seq, "payload": unit.payload_sha256})

    def table(self, role, *, create=False):
        identifier = (self.namespace, TABLES[role])
        try:
            table = self.client.load_table(identifier)
        except NoSuchTableError:
            if not create:
                raise
            table = self.client.create_table(identifier, self.schemas[role], properties=self.table_properties)
        route_s3(table, self.endpoint)
        object_key(table.location(), self.warehouse)
        if (tuple(table.name()[-2:]) != identifier or table.metadata.format_version != 2
                or any(table.properties.get(key) != value for key, value in self.table_properties.items()
                       if key != "format-version")
                or schema_fields(table.schema()) != schema_fields(self.schemas[role])):
            raise ValueError(f"Recovery table is outside the plan or has an unexpected schema: {role}")
        return table

    def observe_table(self, table, role):
        """Prove the whole current table corresponds to a contiguous prefix of complete writes."""
        snapshot = table.current_snapshot()
        chain = []
        while snapshot is not None:
            if len(chain) >= len(self.units):
                raise ValueError(f"Unexpected snapshot ancestry for {role}")
            chain.append(snapshot)
            parent = snapshot.parent_snapshot_id
            snapshot = table.snapshot_by_id(parent) if parent is not None else None
            if snapshot is None and parent is not None:
                raise ValueError(f"Missing snapshot ancestor for {role}")
        observed, expected = {}, []
        for unit, snapshot in zip(self.units, reversed(chain)):
            summary = snapshot.summary.model_dump()
            if (summary.get("operation") != "append" or summary.get(PLAN_PROPERTY) != self.plan["sha256"]
                    or summary.get(WRITER_PROPERTY) != WRITER or summary.get(UNIT_PROPERTY) != self.bind(unit)):
                raise ValueError(f"Unrecognized recovery write for {role} at sequence {unit.seq}")
            read_schema(table, snapshot, role)
            observed[unit.seq] = str(snapshot.snapshot_id)
            expected.extend(unit.rows[role])
        if chain:
            snapshot_objects(table, chain[0], self.warehouse)
            actual = table.scan(snapshot_id=chain[0].snapshot_id).to_arrow().to_pylist()
            def row_key(row):
                return row["seq"], row.get("line", 0)

            if sorted(actual, key=row_key) != sorted(expected, key=row_key):
                raise ValueError(f"Conflicting, duplicate or incomplete committed physical rows for {role}")
        return observed

    def preflight(self, *, create=False):
        if create:
            self.client.create_namespace_if_not_exists(self.namespace)
        tables = {role: self.table(role, create=create) for role in TABLES}
        states = {role: self.observe_table(table, role) for role, table in tables.items()}
        sizes = [len(state) for state in states.values()]
        if max(sizes) - min(sizes) > 1:
            raise ValueError("A recovery table advanced beyond an unfinished transaction")
        return tables, states

    def execute(self, ledger, attempt, *, after_commit=None):
        tables, states = self.preflight(create=True)
        written, reused = 0, 0
        for unit in self.units:
            for role in TABLES:
                table = tables[role]
                existing = states[role].get(unit.seq)
                if existing:
                    ledger.observe(attempt, unit, role, "RECONCILED", self.observation(table, existing, unit, role))
                    reused += 1
                    continue
                ledger.observe(attempt, unit, role, "WRITE_INTENT", self.observation(table, None, unit, role))
                rows = pa.Table.from_pylist(unit.rows[role], schema=schema_to_pyarrow(self.schemas[role]))
                table.append(rows, snapshot_properties={PLAN_PROPERTY: self.plan["sha256"],
                                                       UNIT_PROPERTY: self.bind(unit), WRITER_PROPERTY: WRITER})
                if after_commit:
                    after_commit(unit, role)
                table = tables[role] = self.table(role)
                states[role] = self.observe_table(table, role)
                ledger.observe(attempt, unit, role, "COMMITTED",
                               self.observation(table, states[role][unit.seq], unit, role))
                written += 1
            ledger.observe(attempt, unit, None, "UNIT_COMPLETE", {role: states[role][unit.seq] for role in TABLES})
        return {"table_commits": written, "reconciled_table_writes": reused}

    def observation(self, table, snapshot_id, unit, role):
        return {"table": ".".join(table.name()[-2:]), "table_uuid": str(table.metadata.table_uuid),
                "snapshot_id": snapshot_id, "rows": [{"source_id": row["source_id"], "run_id": row["run_id"],
                    "seq": row["seq"], "revision_id": row["revision_id"], "line": row.get("line")}
                    for row in unit.rows[role]]}

    def verify(self):
        """Check physical replay provenance and run the approved verifier over the full target prefix."""
        started = monotonic()
        cut = self.plan["target_cut"]
        pins, projection, logical = {}, None, None
        try:
            tables, states = self.preflight()
            pins = {role: make_pin(tables[role], role, self.store.identity, cut) for role in TABLES if states[role]}
            evaluation, projection = evaluate(RecoveryCatalog({pin.table: tables[role] for role, pin in pins.items()}),
                                              self.warehouse, self.namespace, self.store, self.capture,
                                              Candidate(cut, pins))
            findings = [Finding("recovery_table_incomplete", role, details={"committed_units": state})
                        for role, state in states.items() if len(state) != len(self.units)]
            evaluation.checks.insert(0, Check.assessed("recovery_writer_provenance_and_complete_objects", findings))
            if findings:
                evaluation.verdict = Verdict.UNVERIFIABLE
                projection = None
            assessment = evaluation.to_dict()
            if assessment["verdict"] == "VERIFIED":
                rows = {role: tables[role].scan(snapshot_id=int(pin.snapshot_id)).to_arrow().to_pylist()
                        for role, pin in pins.items()}
                logical = content(rows, self.schemas)
        except Exception as defect:
            projection = None
            assessment = {"version": cut, "verdict": "UNVERIFIABLE", "evidence": {"status": "NOT_COMPARED"},
                          "checks": [asdict(Check.assessed("recovery_writer_provenance_and_complete_objects", [
                              Finding("recovery_snapshot_unverifiable", details={"error": str(defect)})]))]}
        return {"assessment": assessment, "verdict": assessment["verdict"], "target_cut": cut,
                "selected_cut": cut if assessment["verdict"] == "VERIFIED" else None,
                "pins": {role: asdict(pin) for role, pin in pins.items()}, "warehouse": self.warehouse,
                "namespace": self.namespace, "catalog": self.plan["destination"]["catalog"],
                "logical_history": logical, "latest_invoice_projection": projection,
                "verification_seconds": monotonic() - started}
