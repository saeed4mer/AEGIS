"""Write disposable Parquet and compare pinned Iceberg snapshots across a restart."""

import argparse
import ipaddress
import json
import os
import subprocess
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

from aegis.lakehouse_schema import HISTORY_PROPERTIES, HISTORY_SCHEMAS
from aegis.models import TableHistory
from aegis.snapshots import IcebergReader
from lab.m4a_services import (
    JAVA, PROBE_BUCKET, PROBE_WAREHOUSE, REST, RUNTIME, S3, WAREHOUSE,
    anonymous_status, catalog, client_environment, credentials, health, lakehouse, object_store,
)

ROWS = [[(1, 100)], [(1, 100), (2, 250)]]
PROBE_SCHEMA = Schema(
    NestedField(1, "revision", LongType(), required=True),
    NestedField(2, "amount_fils", LongType(), required=True),
)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def java(root, keys, operation, name, *snapshots):
    classes = RUNTIME / "build" / "classes"
    classpath = os.pathsep.join((str(classes), str(RUNTIME / "runtime" / "*")))
    command = [
        str(JAVA), "-Xmx192m", "-XX:ActiveProcessorCount=2", "-XX:+UseSerialGC",
        "-cp", classpath, "aegis.lakehouse.SnapshotProbe", operation, REST, S3, name,
        *map(str, snapshots),
    ]
    with (root / "java-client.log").open("ab") as log:
        result = subprocess.run(
            command, cwd=root, env=client_environment(keys), stdout=subprocess.PIPE,
            stderr=log, text=True, timeout=75, check=False,
        )
    require(result.returncode == 0, f"Java {operation} failed. See {root / 'java-client.log'}")
    return result.stdout.splitlines()


def create_probe(root, keys, client, name):
    table = client.create_table(name, PROBE_SCHEMA, properties={"format-version": "2"})
    require(table.location().startswith(PROBE_WAREHOUSE + "/"), "Probe table is outside its warehouse")
    table.append(pa.Table.from_arrays(
        [pa.array([1], type=pa.int64()), pa.array([100], type=pa.int64())],
        schema=pa.schema([pa.field(field, pa.int64(), nullable=False) for field in table.schema().column_names]),
    ), snapshot_properties={"aegis.probe.writer": "python"})
    python_id = table.current_snapshot().snapshot_id
    java_id, = map(int, java(root, keys, "append", name))
    require(python_id != java_id, "The two writers returned the same snapshot ID")
    return python_id, java_id


def inspect_probe(root, keys, client, name, snapshots):
    table = client.load_table(name)
    require(table.current_snapshot().snapshot_id == snapshots[-1], "Unexpected current snapshot")
    require(table.snapshot_by_id(snapshots[-1]).parent_snapshot_id == snapshots[0], "Broken snapshot parent")
    history = TableHistory(name, dict(enumerate(snapshots, 1)))
    reader = IcebergReader(client)
    store = object_store(keys)
    java_rows = [tuple(map(int, line.split(","))) for line in java(root, keys, "read", name, *snapshots)]
    expected_java = [(sid, *row) for sid, expected in zip(snapshots, ROWS, strict=True) for row in expected]
    require(sorted(java_rows) == sorted(expected_java), f"Unexpected Java snapshot rows for {name}")
    results = []
    for version, (sid, expected) in enumerate(zip(snapshots, ROWS, strict=True), 1):
        records = reader.read(history.ref(version), history).to_pylist()
        rows = sorted((record["revision"], record["amount_fils"]) for record in records)
        require(rows == expected,
                f"Unexpected Python snapshot rows for {name} at {sid}")
        snap = table.snapshot_by_id(sid)
        writer = ("python", "java")[version - 1]
        require(snap.summary["aegis.probe.writer"] == writer, f"Unexpected writer for {name} at {sid}")
        files = []
        for task in table.scan(snapshot_id=sid).plan_files():
            uri = task.file.file_path
            require(uri.startswith(PROBE_WAREHOUSE + "/") and uri.endswith(".parquet"),
                    f"Unexpected data file URI {uri}")
            with store.open_input_file(uri.removeprefix("s3://")) as source:
                parquet = pq.ParquetFile(source)
                require(source.size() == task.file.file_size_in_bytes and parquet.metadata.num_rows == 1,
                        f"Parquet object disagrees with Iceberg metadata for {uri}")
            files.append({"uri": uri, "bytes": task.file.file_size_in_bytes})
        require(len(files) == version, f"Expected {version} Parquet objects for {name} at {sid}")
        results.append({
            "snapshot_id": sid, "parent_snapshot_id": snap.parent_snapshot_id,
            "writer": writer, "manifest_list": snap.manifest_list, "rows": rows,
            "parquet": sorted(files, key=lambda item: item["uri"]),
        })
    return {"table_uuid": str(table.metadata.table_uuid), "location": table.location(),
            "metadata_location": table.metadata_location, "snapshots": results}


def inspect_history_schemas(client, namespace):
    results = {}
    for table_name, schema in HISTORY_SCHEMAS.items():
        table = client.load_table((namespace, table_name))
        actual = table.schema()
        require(actual.as_struct() == schema.as_struct()
                and set(actual.identifier_field_ids) == set(schema.identifier_field_ids),
                f"Unexpected history schema for {table_name}")
        require(table.metadata.format_version == 2 and table.spec().is_unpartitioned(),
                f"Expected unpartitioned Iceberg v2 history for {table_name}")
        require(table.properties["aegis.history.contract-version"] == "1" and table.current_snapshot() is None,
                f"Expected an empty v1 history table for {table_name}")
        results[table_name] = {"table_uuid": str(table.metadata.table_uuid), "schema_id": actual.schema_id,
                               "identifier_field_ids": actual.identifier_field_ids, "location": table.location()}
    return results


def socket_inventory(pid, *, active):
    result = subprocess.check_output(["netstat.exe", "-ano"], text=True, timeout=12)
    sockets = []
    for line in result.splitlines():
        fields = line.split()
        if not fields or fields[-1] != str(pid):
            continue
        if fields[0] == "UDP" or (fields[0] == "TCP" and fields[-2] == "LISTENING"):
            sockets.append(fields[1])
    if active:
        require({"127.0.0.1:18181", "127.0.0.1:18333"} <= set(sockets),
                f"Expected catalog and S3 listeners. Windows reported {sockets} for PID {pid}")
        require(all(ipaddress.ip_address(endpoint.rsplit(":", 1)[0].strip("[]")).is_loopback
                    for endpoint in sockets), f"Unexpected non-loopback listener: {sockets}")
    else:
        require(not sockets, f"Lifecycle left listeners owned by PID {pid}: {sockets}")
    return sorted(set(sockets))


def resource_sample(pid):
    command = (f"Get-Process -Id {pid} | Select-Object WorkingSet64,PeakWorkingSet64,PrivateMemorySize64,CPU "
               "| ConvertTo-Json -Compress")
    return json.loads(subprocess.check_output(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command], text=True, timeout=15,
    ))


def verify(root):
    root.mkdir(parents=True)
    namespace = "m4a_probe_" + uuid4().hex[:12]
    names = [f"{namespace}.revisions", f"{namespace}.amount_check"]
    started = time.monotonic()
    with lakehouse(root) as (keys, first):
        first["ready_seconds"] = round(time.monotonic() - started, 3)
        first["listeners"] = socket_inventory(first["pid"], active=True)
        first["anonymous_http"] = {
            "s3": anonymous_status(f"{S3}/{PROBE_BUCKET}?list-type=2"),
            "catalog": anonymous_status(f"{REST}/v1/{PROBE_BUCKET}/namespaces"),
        }
        require(all(code in (401, 403) for code in first["anonymous_http"].values()),
                "Expected both endpoints to reject anonymous access")
        client = catalog(keys, PROBE_WAREHOUSE)
        client.create_namespace(namespace)
        snapshots = {name: create_probe(root, keys, client, name) for name in names}
        for table_name, schema in HISTORY_SCHEMAS.items():
            client.create_table((namespace, table_name), schema, properties=HISTORY_PROPERTIES)
        expected_tables = {tuple(name.split(".")) for name in names}
        expected_tables.update((namespace, name) for name in HISTORY_SCHEMAS)
        require(set(client.list_tables(namespace)) == expected_tables,
                "REST catalog registration differs from the expected tables")
        before = {name: inspect_probe(root, keys, client, name, ids) for name, ids in snapshots.items()}
        schemas = inspect_history_schemas(client, namespace)
        first["after_io"] = resource_sample(first["pid"])
    socket_inventory(first["pid"], active=False)
    require(first["exit_code"] == 0 and not first["forced_stop"], "First shutdown did not complete cleanly")
    started = time.monotonic()
    with lakehouse(root) as (keys, second):
        second["ready_seconds"] = round(time.monotonic() - started, 3)
        second["listeners"] = socket_inventory(second["pid"], active=True)
        client = catalog(keys, PROBE_WAREHOUSE)
        after = {name: inspect_probe(root, keys, client, name, ids) for name, ids in snapshots.items()}
        require(after == before, "Pinned snapshot metadata, rows or objects changed after restart")
        require(inspect_history_schemas(client, namespace) == schemas, "History table schemas changed after restart")
        require(not catalog(keys, WAREHOUSE).list_namespaces(), "Probe touched the business warehouse")
        second["after_io"] = resource_sample(second["pid"])
    socket_inventory(second["pid"], active=False)
    require(second["exit_code"] == 0 and not second["forced_stop"], "Restarted service did not stop cleanly")
    report = {
        "catalog": REST, "s3": S3, "warehouse": PROBE_WAREHOUSE,
        "tables": before, "history_schemas": schemas, "restart_recheck": "passed by Java and Python",
        "first_process": first, "restarted_process": second,
        "storage_bytes": sum(path.stat().st_size for path in (root / "seaweed").rglob("*") if path.is_file()),
    }
    output = root / "m4a-results.json"
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(names)} tables with two pinned snapshots each before and after restart. {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("verify", "serve", "health"))
    parser.add_argument("--root", required=True, type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    if args.action == "verify":
        verify(root)
    elif args.action == "health":
        health(credentials(root))
        print(f"S3 {S3} and Iceberg REST {REST} are ready")
    else:
        with lakehouse(root):
            print(f"S3 {S3} and Iceberg REST {REST} are ready", flush=True)
            try:
                input("Press Enter to stop the lakehouse.\n")
            except (EOFError, KeyboardInterrupt):
                pass


if __name__ == "__main__":
    main()
