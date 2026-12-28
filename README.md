# Project AEGIS

AEGIS checks whether historical invoice headers, line items and tax records can be recovered as a consistent set. It reads exact Iceberg snapshots and compares each record with independent evidence before recommending a recovery point. Every report holds release for review.

## Run on Windows

Open PowerShell in the repository root. The tested interpreter was 64-bit Python 3.13.7. The probe also declares support for Python 3.12. The pinned environment below was verified on 3.13.7.

```powershell
python --version
python -m venv .venv
& ./.venv/Scripts/python.exe -m pip install -r requirements.txt
& ./.venv/Scripts/python.exe -m pip check
```

The first setup needs access to a package index or a local wheel cache. The probe and tests run offline after installation. The next commands put temporary Iceberg data on the same drive as the repository for the current PowerShell session.

```powershell
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& ./.venv/Scripts/python.exe ./lab/iceberg_restore_probe.py
& ./.venv/Scripts/python.exe -m unittest discover -s tests -v
```

The probe prints five summary lines and cleans up its warehouse when it exits. The regression suite checks those lines and verifies the snapshots and data files on disk while its warehouse is open.

## Run the M1 verifier

```powershell
& ./.venv/Scripts/python.exe -m aegis all
& ./.venv/Scripts/python.exe -m aegis mixed --format json
& ./.venv/Scripts/python.exe -m aegis corrupted --max-candidates 1
```

Each invocation builds a temporary synthetic warehouse with real Iceberg metadata and Parquet files. Choose `clean`, `mixed`, `corrupted`, `missing-evidence`, `history-gaps` or `all`. JSON output is a report object for one scenario or an array for `all`. The process exits with `0` when every scenario verifies, `2` for a completed refusal, or `3` when any search is incomplete. The `all` demo normally exits with `2` because the missing-evidence case must refuse certification.

## Use the Python engine

From the repository root, pass a PyIceberg catalog to `IcebergReader` and call `verify` with the actual inventory and independent Arrow records. The version numbers, snapshot IDs and rows below are placeholders for the caller's inputs.

```python
from aegis.models import Evidence, TableHistory
from aegis.planner import verify
from aegis.snapshots import IcebergReader

histories = {
    "headers": TableHistory("sales.headers", header_snapshot_ids),
    "lines": TableHistory("sales.lines", line_snapshot_ids),
    "tax": TableHistory("sales.tax", tax_snapshot_ids),
}
evidence = {
    5: Evidence("independent ledger export", expected_arrow_tables, complete=True),
}
result = verify("recovery-review", IcebergReader(catalog), histories, evidence)
print(result.to_json())
```

Each inventory map has logical integer versions as keys and exact Iceberg snapshot IDs as values. Supply only complete business snapshots in those maps, and list known overwrite intermediates via `TableHistory.intermediate`. Supply a `version_property` when the snapshot metadata carries a field identifying the logical version. Set `complete=True` only when the independent source attests to full coverage for the version.

- [M1 completion report](docs/M1_COMPLETION.md) explains the verifier, report schema, actual results and limits.
- [M0 completion report](docs/M0_COMPLETION.md) records the original experiment and its verification evidence.
- [Project specification](PROJECT_SPEC.md), [status](PROJECT_STATUS.md) and [handoff](HANDOFF.md) document the roadmap and approval boundary.
