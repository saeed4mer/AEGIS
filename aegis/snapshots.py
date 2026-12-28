"""Read only the requested physical snapshot from the supplied Iceberg catalog."""

from functools import lru_cache


class SnapshotReadError(Exception):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code


class IcebergReader:
    def __init__(self, catalog, *, cache_size=0, snapshot_properties=None):
        self.catalog = catalog
        self._snapshot_properties = tuple((snapshot_properties or {}).items())
        self._scan = lru_cache(maxsize=cache_size)(self._scan_uncached)

    def read(self, ref, history):
        sid = ref.snapshot_id
        if type(sid) is not int or not 0 < sid < 2**63:
            raise SnapshotReadError("invalid_snapshot_id", "Expected a positive signed 64-bit snapshot ID")
        if sid in history.intermediate:
            raise SnapshotReadError("intermediate_snapshot", "Inventory marks this snapshot as intermediate")
        if sum(mapped_id == sid for mapped_id in history.complete.values()) > 1:
            raise SnapshotReadError("ambiguous_snapshot_mapping", "Snapshot is mapped to multiple logical versions")
        try:
            return self._scan(ref, history.version_property)
        except SnapshotReadError:
            raise
        except Exception as exc:
            raise SnapshotReadError("snapshot_unreadable", f"{type(exc).__name__}: {exc}") from exc

    def _scan_uncached(self, ref, version_property):
        table = self.catalog.load_table(ref.table)
        snapshot = table.snapshot_by_id(ref.snapshot_id)
        if snapshot is None:
            raise SnapshotReadError("snapshot_not_found", "Snapshot is absent from this table's metadata")
        if version_property and (
            snapshot.summary is None or snapshot.summary.get(version_property) != str(ref.version)
        ):
            raise SnapshotReadError("snapshot_version_mismatch", "Snapshot metadata disagrees with the logical version")
        for key, value in self._snapshot_properties:
            if snapshot.summary is None or snapshot.summary.get(key) != value:
                raise SnapshotReadError("snapshot_provenance_mismatch", f"Snapshot metadata disagrees with {key}")
        return table.scan(snapshot_id=ref.snapshot_id).to_arrow()
