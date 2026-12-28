"""Business record contracts and logical-to-physical snapshot identities."""

from dataclasses import dataclass, field
from typing import Mapping

import pyarrow as pa


FIELDS = {
    "headers": ("id", "gross"),
    "lines": ("id", "line", "net"),
    "tax": ("id", "tax"),
}
KEY_WIDTH = {"headers": 1, "lines": 2, "tax": 1}


@dataclass(frozen=True)
class SnapshotRef:
    table: str
    version: int
    snapshot_id: int


@dataclass(frozen=True)
class TableHistory:
    """Caller-supplied inventory for one table in the recovery catalog."""

    table: str
    complete: Mapping[int, int]
    intermediate: frozenset[int] = frozenset()
    version_property: str | None = None

    def __post_init__(self):
        if any(type(version) is not int or version < 1 for version in self.complete):
            raise ValueError("Logical versions must be positive integers")
        if any(type(sid) is not int or sid <= 0 for sid in self.intermediate):
            raise ValueError("Intermediate snapshot IDs must be positive integers")

    def ref(self, version):
        return SnapshotRef(self.table, version, self.complete[version])


@dataclass(frozen=True)
class Evidence:
    """An independent source's attestation of coverage for a logical version."""

    source: str
    records: Mapping[str, pa.Table] = field(default_factory=dict)
    complete: bool = False
