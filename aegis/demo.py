"""Create the reproducible local demo warehouse. Writes are confined to this fixture."""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
from pyiceberg.catalog.sql import SqlCatalog

from lab.iceberg_restore_probe import BATCHES, IDS, fixture

from .models import Evidence, FIELDS, TableHistory
from .snapshots import IcebergReader


SCENARIOS = {
    "clean": (range(1, 7),) * 3,
    "mixed": (range(1, 7), range(1, 6), range(1, 7)),
    "corrupted": (range(1, 8),) * 3,
    "missing-evidence": (range(1, 8),) * 3,
    "history-gaps": ((1, 2, 4, 6), (1, 2, 3, 5), (1, 2, 4, 6)),
}


@dataclass
class Demo:
    reader: IcebergReader
    histories: dict
    evidence: dict

    def available(self, version_sets):
        return {
            role: replace(self.histories[role], complete={
                version: self.histories[role].complete[version] for version in versions
            })
            for role, versions in zip(FIELDS, version_sets, strict=True)
        }


@contextmanager
def warehouse(*, cache_size=0):
    with TemporaryDirectory(prefix="aegis-") as directory:
        catalog = SqlCatalog("demo", uri="sqlite:///:memory:",
                             warehouse=Path(directory).as_posix())
        try:
            catalog.create_namespace("demo")
            rng = np.random.default_rng(123)
            versions = {role: {} for role in FIELDS}
            evidence = {}
            for version in (*BATCHES, 7):
                net = rng.permutation(IDS + 500) * 100
                evidence[version] = Evidence("synthetic source fixture", fixture(net), complete=True)
                recovered = net.copy()
                if version == 7:
                    recovered[[0, 1]] = recovered[[1, 0]]
                for role, frame in fixture(recovered).items():
                    name = f"demo.{role}"
                    if version == 1:
                        table = catalog.create_table(name, schema=frame.schema)
                        table.append(frame, snapshot_properties={"batch": str(version)})
                    else:
                        table = catalog.load_table(name)
                        table.overwrite(frame, snapshot_properties={"batch": str(version)})
                    versions[role][version] = table.current_snapshot().snapshot_id

            histories = {}
            for role in FIELDS:
                name = f"demo.{role}"
                snapshots = catalog.load_table(name).snapshots()
                intermediate = frozenset(
                    snapshot.snapshot_id for snapshot in snapshots
                    if snapshot.summary.operation.value == "delete"
                )
                histories[role] = TableHistory(name, versions[role], intermediate, "batch")
            yield Demo(IcebergReader(catalog, cache_size=cache_size), histories, evidence)
        finally:
            catalog.engine.dispose()
