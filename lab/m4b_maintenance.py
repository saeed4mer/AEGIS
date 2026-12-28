"""Exercise field-ID evolution, exact Java reads and a real Iceberg file rewrite."""

import os
from subprocess import PIPE, run

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.exceptions import ValidationError
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, StringType

from aegis.history import AMOUNTS, TABLES, inventory_candidate, verify
from aegis.lakehouse_schema import HISTORY_PROPERTIES, HISTORY_SCHEMAS
from lab.m3a_verify import require
from lab.m4a_services import JAVA, REST, RUNTIME, S3, WAREHOUSE, client_environment
from lab.m4b_stream import ensure_tables, save


def java_probe(root, keys, action, identifier, *snapshot_ids):
    classpath = os.pathsep.join((str(RUNTIME / "build" / "classes"), str(RUNTIME / "runtime" / "*")))
    command = [str(JAVA), "-Xmx192m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=2", "-cp", classpath,
               "aegis.lakehouse.HistoryMaintenance", action, REST, S3, WAREHOUSE, identifier, *map(str, snapshot_ids)]
    with (root / "java-history.log").open("ab") as log:
        result = run(command, cwd=root, env=client_environment(keys), stdout=PIPE, stderr=log, timeout=90, text=True)
    require(result.returncode == 0, f"Java {action} failed. See {root / 'java-history.log'}")
    return result.stdout.splitlines()


def compare_clients(root, keys, client, role, table_name, snapshots):
    expected = []
    table = client.load_table(table_name)
    for sid in snapshots:
        for row in table.scan(snapshot_id=int(sid)).to_arrow().to_pylist():
            line = (sid, row["source_id"], row["run_id"], row["seq"], row["invoice_id"], row["revision_id"],
                    row["input_kind"], row.get("line", 0), row[AMOUNTS[role]])
            expected.append(",".join(map(str, line)))
    actual = java_probe(root, keys, "read", table_name, *snapshots)
    require(sorted(actual) == sorted(expected), f"Cross-client exact snapshot read differs for {table_name}")
    return len(actual)


def explore_partitions(client, namespace, rows):
    schema = HISTORY_SCHEMAS[TABLES["headers"]]
    by_invoice = PartitionSpec(PartitionField(source_id=4, field_id=1000, transform=IdentityTransform(),
                                             name="invoice_id_partition"))
    counts = {}
    for name, layout in (("layout_unpartitioned", PartitionSpec()), ("layout_by_invoice", by_invoice)):
        table = client.create_table((namespace, name), schema, partition_spec=layout, properties=HISTORY_PROPERTIES)
        table.append(rows)
        invoice = rows["invoice_id"][0].as_py()
        plans = list(table.scan().plan_files())
        filtered = table.scan(row_filter=EqualTo("invoice_id", invoice))
        counts[name] = {"total_files": len(plans), "invoice_filter_files": len(list(filtered.plan_files())),
                        "invoice_filter_rows": filtered.to_arrow().num_rows, "invoice_id": invoice}
    return counts


def reject_unknown_schema(root, client, store, capture, originals):
    namespace = "m4_unknown_schema"
    ensure_tables(client, namespace)
    for role, rows in originals.items():
        table = client.load_table((namespace, TABLES[role]))
        if role == "headers":
            with table.update_schema() as update:
                update.add_column("unrecognized_amount", LongType(), required=False)
            rows = pa.Table.from_pylist([dict(row, unrecognized_amount=1) for row in rows.to_pylist()],
                                       schema=schema_to_pyarrow(table.schema()))
        table.append(rows)
    pin = inventory_candidate(client, namespace, store.identity, 4)
    result = verify(client, WAREHOUSE, namespace, store, capture, [pin], catalog_uri=REST)
    require(result["verdict"] == "UNVERIFIABLE" and result["latest_invoice_projection"] is None
            and any(finding["code"] == "history_snapshot_unverifiable" and finding["table"] == "headers"
                    for check in result["candidates"][0]["checks"] for finding in check["findings"]),
            "Verification silently accepted an unknown monetary field")
    save(root / "unsupported-monetary-schema.json", result)


def maintenance(root, keys, client, source, earlier, newest, capture, store):
    cross_client = {}
    for role, pin in newest.pins.items():
        snapshots = [earlier.pins[role].snapshot_id, pin.snapshot_id]
        cross_client[role] = {"snapshot_ids": snapshots,
                              "rows": compare_clients(root, keys, client, role, pin.table, snapshots)}
    namespace = "m4_evolution"
    ensure_tables(client, namespace)
    originals = {role: client.load_table(pin.table).scan(snapshot_id=int(pin.snapshot_id)).to_arrow()
                 for role, pin in newest.pins.items()}
    for role, original in originals.items():
        table = client.load_table((namespace, TABLES[role]))
        for seq in (1, 2, 3):
            table.append(original.filter(pc.equal(original["seq"], seq)), snapshot_properties={"aegis.drill": "copy"})
    old = inventory_candidate(client, namespace, store.identity, 3)
    header = client.load_table((namespace, TABLES["headers"]))
    with header.transaction() as transaction:
        with transaction.update_schema() as update:
            update.add_column("purchase_reference", StringType(), required=False)
        transaction.set_properties({"aegis.history.contract-version": "2"})
    header.refresh()
    require(header.schema().find_field("purchase_reference").field_id == 11, "Optional field ID was not preserved")
    rejected_type = None
    try:
        with header.update_schema() as update:
            update.update_column("gross_fils", field_type=StringType())
    except (TypeError, ValueError, ValidationError) as defect:
        rejected_type = str(defect)
    require(rejected_type, "Iceberg accepted an incompatible monetary type")

    for role, original in originals.items():
        table = client.load_table((namespace, TABLES[role]))
        rows = original.filter(pc.equal(original["seq"], 4))
        if role == "headers":
            rows = pa.Table.from_pylist([dict(row, purchase_reference="PO-LAB-004", contract_version=2)
                                         for row in rows.to_pylist()], schema=schema_to_pyarrow(table.schema()))
        table.append(rows, snapshot_properties={"aegis.drill": "compatible_optional_field"})
    evolved = inventory_candidate(client, namespace, store.identity, 4)
    for role, pin in evolved.pins.items():
        table = client.load_table(pin.table)
        with table.manage_snapshots() as update:
            update.create_tag(int(old.pins[role].snapshot_id), "aegis_cut_3")
            update.create_tag(int(pin.snapshot_id), "aegis_cut_4")
        table.refresh()
        require(table.refs()["aegis_cut_3"].snapshot_id == int(old.pins[role].snapshot_id)
                and table.refs()["aegis_cut_4"].snapshot_id == int(pin.snapshot_id), "Snapshot retention tag did not persist")

    def checked(label, candidate):
        result = verify(client, source.warehouse, namespace, store, capture, [candidate], catalog_uri=REST)
        save(root / f"{label}.json", result)
        require(result["verdict"] == "VERIFIED", f"Could not verify {label}: {result['candidates']}")
        return result

    checked("evolution-prior-snapshot", old)
    checked("evolution-current", evolved)
    header_pin = evolved.pins["headers"]
    table = client.load_table(header_pin.table)
    old_rows = table.scan(snapshot_id=int(old.pins["headers"].snapshot_id)).to_arrow().to_pylist()
    before = table.scan(snapshot_id=int(header_pin.snapshot_id)).to_arrow().to_pylist()
    require(len(old_rows) == 3 and all(row.get("purchase_reference") is None for row in old_rows)
            and {row["seq"]: row["purchase_reference"] for row in before} == {1: None, 2: None, 3: None, 4: "PO-LAB-004"},
            "Optional field broke pre-evolution data semantics")
    compact_id, = java_probe(root, keys, "compact", header_pin.table, header_pin.snapshot_id)
    compacted = inventory_candidate(client, namespace, store.identity, 4)
    new_pin = compacted.pins["headers"]
    require(compact_id == new_pin.snapshot_id and new_pin.summary["operation"] == "replace"
            and len(new_pin.data_files) == 1 and len(header_pin.data_files) > 1, "No real Iceberg rewrite occurred")
    compacted_header = client.load_table(header_pin.table)
    after = compacted_header.scan(snapshot_id=int(compact_id)).to_arrow().to_pylist()
    require(sorted(before, key=lambda r: r["seq"]) == sorted(after, key=lambda r: r["seq"]),
            "Compaction changed logical history rows")
    require(compacted_header.refs()["aegis_cut_4"].snapshot_id == int(header_pin.snapshot_id), "Recovery tag moved")
    checked("compacted-history", compacted)
    checked("pre-compaction-history", evolved)
    compare_clients(root, keys, client, "headers", header_pin.table,
                    [old.pins["headers"].snapshot_id, header_pin.snapshot_id, compact_id])
    reject_unknown_schema(root, client, store, capture, originals)
    save(root / "maintenance-observed.json", {"cross_client": cross_client, "prior_header": old.pins["headers"].snapshot_id,
         "pre_compaction_header": header_pin.snapshot_id, "compacted_header": compact_id,
         "before_data_files": header_pin.data_files, "after_data_files": new_pin.data_files,
         "monetary_type_rejected": rejected_type,
         "purchase_reference": next(row["purchase_reference"] for row in before if row["seq"] == 4),
         "logical_rows_preserved": len(after), "partitions": explore_partitions(client, namespace, originals["headers"])})
