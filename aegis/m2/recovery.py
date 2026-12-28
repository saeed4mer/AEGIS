"""Verify durable Iceberg candidates using only local catalogs and exported files."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

from ..models import FIELDS, TableHistory
from ..planner import verify
from ..reporting import Verdict
from ..snapshots import IcebergReader
from .store import EvidenceError, EvidenceStore, Identity


CUT_PROPERTY = "aegis.cut"


def snapshot_provenance(identity):
    return {"aegis.source": identity.source_id, "aegis.run": identity.run_id}


def open_catalog(root, *, read_only=False):
    database = (root / "catalog.sqlite").resolve()
    warehouse = (root / "warehouse").resolve().as_posix()
    if read_only:
        return SqlCatalog("m2", uri=f"sqlite:///{database.as_uri()}?mode=ro&uri=true",
                          warehouse=warehouse, init_catalog_tables="false")
    return SqlCatalog("m2", uri=f"sqlite:///{database.as_posix()}", warehouse=warehouse)


def verify_recovery(root, evidence_dir, cuts=None):
    root = Path(root)
    inventory = json.loads((root / "inventory.json").read_text(encoding="utf-8"))
    identity = Identity(**inventory["identity"])
    histories = {}
    for role in FIELDS:
        entry = inventory["tables"][role]
        histories[role] = TableHistory(entry["table"], {
            int(cut): int(snapshot_id) for cut, snapshot_id in entry["complete"].items()
            if cuts is None or int(cut) in cuts
        }, frozenset(int(sid) for sid in entry["intermediate"]), CUT_PROPERTY)

    store = EvidenceStore(evidence_dir, identity)
    evidence, errors = {}, {}
    candidates = sorted(set().union(*(history.complete for history in histories.values())))
    for cut in candidates:
        try:
            evidence[cut] = store.expected(cut)
        except EvidenceError as exc:
            errors[cut] = str(exc)

    catalog = open_catalog(root, read_only=True)
    try:
        report = verify(root.name, IcebergReader(catalog, snapshot_properties=snapshot_provenance(identity)),
                        histories, evidence)
    finally:
        catalog.engine.dispose()
    return report, {
        "identity": asdict(identity), "highest_evidenced_candidate_cut": max(evidence, default=None),
        "evidence_issues": errors, "verification": json.loads(report.to_json()),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--cut", type=int, action="append", help="Restrict to a declared commit cut. Repeatable.")
    args = parser.parse_args()
    report, result = verify_recovery(args.recovery, args.evidence, args.cut)
    print(json.dumps(result, indent=2))
    return {Verdict.VERIFIED: 0, Verdict.SEARCH_INCOMPLETE: 3}.get(report.verdict, 2)


if __name__ == "__main__":
    raise SystemExit(main())
