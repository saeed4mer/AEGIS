"""Faults are scoped to a fresh recovery run and its disposable copies."""

from dataclasses import asdict, replace
from pathlib import Path
import re
from uuid import UUID

import pyarrow as pa
import pyarrow.compute as pc

from aegis.history import Pin
from aegis.recovery import object_key
from lab.m4a_services import LakehouseInstance, REPO
from lab.m4b_stream import read, save

SCENARIOS = ("clean", "partial", "missing-revision", "duplicate", "conflicting-row",
             "wrong-invoices", "missing-evidence", "damaged-evidence", "missing-object",
             "writer-conflict", "upstream-conflict", "interrupted", "reference-leak")


class RecoveryRun:
    def __init__(self, root, run_id, *, create=False):
        self.run_id = str(UUID(run_id))
        if self.run_id != run_id:
            raise ValueError("Supply a canonical recovery run UUID")
        self.token = UUID(run_id).hex
        runs = REPO / "runs"
        self.root = Path(root).absolute()
        if self.root.parent != runs or self.root.resolve() != self.root or not re.fullmatch(
                r"m5-[a-z0-9-]+", self.root.name):
            raise ValueError("Use a fresh direct directory named runs/m5-<name> inside the repository")
        self.instance = LakehouseInstance((f"aegis-m5-{self.token}",), 4000)
        self.warehouse = f"s3://{self.instance.buckets[0]}"
        marker = self.child("recovery-run.json")
        contents = {"recovery_run_id": self.run_id, "warehouse": self.warehouse}
        if create:
            self.root.mkdir(parents=True)
            save(marker, contents)
        elif read(marker) != contents:
            raise ValueError("Recovery run marker does not match the explicit run UUID")

    def child(self, *parts):
        path = self.root.joinpath(*parts)
        if path.resolve() != path or not path.is_relative_to(self.root):
            raise ValueError("Recovery paths must stay inside the dedicated run and cannot traverse links")
        return path

    def bundle(self, scenario):
        if scenario not in SCENARIOS:
            raise ValueError("Unknown recovery scenario")
        return self.child("bundles", scenario)

    def namespace(self, scenario, cut):
        self.bundle(scenario)
        if type(cut) is not int or cut <= 0:
            raise ValueError("A disposable namespace requires a positive recovery cut")
        return f"m5_{self.token}_{scenario.replace('-', '_')}_{cut}"

    def evidence_fault(self, scenario, files):
        if scenario not in ("missing-evidence", "damaged-evidence"):
            raise ValueError("Evidence faults require a dedicated evidence scenario")
        self.bundle(scenario)
        paths = [self.child("bundles", scenario, "evidence", name) for name in files]
        if any(path.parent != self.bundle(scenario) / "evidence" for path in paths):
            raise ValueError("Evidence fault cannot modify any other directory")
        if scenario == "missing-evidence":
            for path in paths:
                path.unlink()
        else:
            for path in paths:
                with path.open("ab") as stream:
                    stream.write(b"\nM5 controlled evidence damage\n")
        return {"operation": scenario, "files": [path.name for path in paths]}

    def delete_recovery_object(self, store, scenario, entry, uri):
        if scenario != "missing-object" or entry["namespace"] != self.namespace(scenario, entry["through"]):
            raise ValueError("Object faults require the dedicated missing-object namespace")
        pin = entry["restore"]
        namespace = entry["namespace"]
        if (pin["table"] != f"{namespace}.invoice_header_history" or namespace not in pin["location"].split("/")
                or uri not in pin["data_files"] or uri not in entry["files"]):
            raise ValueError("Target must be a validated data object from this disposable header table")
        object_key(pin["location"], self.warehouse)
        key = object_key(uri, pin["location"] + "/data")
        store.delete_file(key)
        return {"operation": "delete_recovery_parquet", "uri": uri, "snapshot_id": pin["snapshot_id"]}

    def inject_primary_reference(self, table, entry, primary_file):
        pin = Pin(**entry["restore"])
        namespace = self.namespace("reference-leak", entry["through"])
        if (entry["namespace"] != namespace or pin.table != f"{namespace}.invoice_header_history"
                or ".".join(table.name()[-2:]) != pin.table or table.location() != pin.location
                or str(table.metadata.table_uuid) != pin.table_uuid
                or primary_file.file_path not in entry["origin"]["pin"]["data_files"]):
            raise ValueError("Reference faults require the disposable reference-leak header table")
        object_key(table.location(), self.warehouse)
        with table.transaction() as transaction:
            with transaction.update_snapshot(snapshot_properties={
                "aegis.restore.binding": pin.summary["aegis.restore.binding"],
            }).fast_append() as append:
                append.append_data_file(primary_file)
        snapshot = table.current_snapshot()
        entry["restore"] = asdict(replace(pin, snapshot_id=str(snapshot.snapshot_id), schema_id=snapshot.schema_id,
                                          metadata_location=table.metadata_location,
                                          summary=snapshot.summary.model_dump(),
                                          data_files=tuple(sorted((*pin.data_files, primary_file.file_path)))))
        return {"operation": "append_foreign_data_reference", "uri": primary_file.file_path,
                "snapshot_id": str(snapshot.snapshot_id)}


def transform(scenario, role, rows):
    if scenario == "missing-revision":
        return rows.filter(pc.not_equal(rows["seq"], 2)), {"operation": "omit_revision", "seq": 2, "role": role}
    if scenario in ("duplicate", "conflicting-row") and role == "headers":
        repeated = rows.filter(pc.equal(rows["seq"], 3))
        if scenario == "conflicting-row":
            repeated = repeated.set_column(
                repeated.schema.get_field_index("gross_fils"), repeated.schema.field("gross_fils"),
                pc.add(repeated["gross_fils"], 21))
        return pa.concat_tables([rows, repeated]), {"operation": scenario, "seq": 3, "role": role}
    if scenario == "wrong-invoices":
        invoice = rows["invoice_id"]
        altered = pc.if_else(pc.equal(invoice, 202), 303, pc.if_else(pc.equal(invoice, 303), 202, invoice))
        return rows.set_column(rows.schema.get_field_index("invoice_id"), rows.schema.field("invoice_id"), altered), {
            "operation": "swap_invoice_assignments", "invoice_ids": [202, 303], "role": role}
    return rows, None
