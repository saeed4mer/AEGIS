"""Explicit Windows SeaweedFS test. Run separately from portable discovery."""

from pathlib import Path
from unittest import TestCase
from uuid import uuid4

import pyarrow as pa
from pyiceberg.exceptions import ForbiddenError

from aegis.recovery import object_key, route_s3
from lab.m4a_services import LakehouseInstance, catalog, lakehouse, object_store
from lab.m4b_stream import read, save


class StoragePermissions(TestCase):
    def test_reader_and_separate_writer(self):
        root = Path("runs").resolve() / f"permissions-{uuid4().hex}"
        root.mkdir(parents=True)
        instance = LakehouseInstance(("aegis-disposable",), 4000)
        warehouse = "s3://" + instance.buckets[0]
        print(f"Disposable permission test in {root}", flush=True)
        with lakehouse(root, instance) as (keys, _):
            client = catalog(keys, warehouse, instance)
            client.create_namespace("sandbox")
            table = client.create_table("sandbox.t", pa.schema([("id", pa.int64())]))
            table.append(pa.table({"id": [9]}))
            pin = table.current_snapshot().snapshot_id
            obj = object_key(next(iter(table.scan().plan_files())).file.file_path, warehouse)

        with lakehouse(root, instance, verification=True) as (reader, _):
            self.assertNotEqual(reader["catalog"], keys["catalog"])
            self.assertNotEqual(reader["objects"], keys["objects"])
            client = catalog(reader, warehouse, instance)
            table = client.load_table("sandbox.t")
            route_s3(table, instance.s3)
            storage = object_store(reader, instance)
            self.assertEqual(table.scan(snapshot_id=pin).to_arrow().to_pylist(), [{"id": 9}])
            with storage.open_input_file(obj) as stream:
                self.assertEqual(stream.read(4), b"PAR1")
            with self.assertRaisesRegex(OSError, "ACCESS_DENIED"):
                table.append(pa.table({"id": [10]}))
            with self.assertRaisesRegex(OSError, "ACCESS_DENIED"):
                storage.delete_file(obj)
            with self.assertRaises(ForbiddenError):
                client.create_namespace("unauthorized")
            self.assertEqual(client.list_namespaces(), [("sandbox",)])
            self.assertEqual(client.load_table("sandbox.t").current_snapshot().snapshot_id, pin)
            self.assertEqual(table.scan(snapshot_id=pin).to_arrow().to_pylist(), [{"id": 9}])
            save(root / "report.json", {"snapshot": pin, "release_status": "HELD"})
            self.assertEqual(read(root / "report.json")["snapshot"], pin)

        with lakehouse(root, instance, replay=True) as (writer, _):
            self.assertNotEqual(reader["objects"], writer["objects"])
            table = catalog(writer, warehouse, instance).load_table("sandbox.t")
            table.append(pa.table({"id": [11]}))
            self.assertCountEqual(table.scan().to_arrow().to_pylist(), [{"id": 9}, {"id": 11}])
