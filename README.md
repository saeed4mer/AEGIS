# Project AEGIS

AEGIS checks whether historical invoice headers, line items and tax records can be recovered as a consistent set. It reads exact Iceberg snapshots and compares each record with independent evidence before recommending a recovery point. Every report holds business release for review.

## Run M6 controlled recovery

Start with the M5 `partial` assessment. M6 verifies the selected cut 2 snapshots, plans replay of sequences 3–4 from retained Kafka revisions, and writes the repaired history to a separate native Iceberg warehouse. The runbook covers dry-run planning, interruption, retry, full-prefix verification, repeated execution, read-only approval and rollback. It also runs the genuine Flink quarantine and safe redrive drill. [M6 runbook and completion report](docs/M6_COMPLETION.md)

## Run the M5 disaster recovery lab

Use the existing native PostgreSQL, Kafka, Debezium, Flink and SeaweedFS setup and builds from the [M4 runbook](docs/M4_COMPLETION.md#reproduce-on-windows). In PowerShell from the repository root, choose a fresh `runs/m5-<name>` directory and generate a recovery run UUID.

```powershell
$m5Run = [guid]::NewGuid().ToString()
& .venv/Scripts/python.exe -u -m lab.m5_demo demo --root runs/m5-repeat --run-id $m5Run --scenario all
```

The command generates and streams a synthetic source run, copies exact snapshots to a second warehouse, stops the primary services, and launches a separate verifier for each selected scenario. Each scenario writes `bundles/<scenario>/assessment.json` and a terminal verdict. Use `--help` for individual scenarios. For a stopped run, use `reopen` with the same directory and UUID and a single scenario to start only recovery storage and run another assessment. The [M5 completion report](docs/M5_COMPLETION.md) includes the runbook, report contract and measured results.

## Run on Windows

Open PowerShell in the repository root. The tested interpreter was 64-bit Python 3.13.7. The probe also declares support for Python 3.12. The pinned environment below was verified on 3.13.7.

```powershell
python --version
python -m venv .venv
& ./.venv/Scripts/python.exe -m pip install -r requirements.txt
& ./.venv/Scripts/python.exe -m pip check
```

The first setup needs access to a package index or a local wheel cache. The probe and tests run locally after installation. Set up PostgreSQL using the M2 instructions below before running the complete suite. The next commands put temporary Iceberg data on the same drive as the repository for the current PowerShell session.

```powershell
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& ./.venv/Scripts/python.exe ./lab/iceberg_restore_probe.py
& ./.venv/Scripts/python.exe -m unittest discover -s tests -v
```

The probe prints five summary lines and cleans up its warehouse when it exits. The regression suite checks those lines and verifies the snapshots and data files on disk while its warehouse is open.

## Run the M2 offline recovery drill

Follow the [PostgreSQL setup](docs/M2_ARCHITECTURE.md#windows-setup-and-shutdown) to set `AEGIS_PG_BIN` to a native PostgreSQL `bin` directory. The full regression suite includes the real PostgreSQL integration tests. The tests also detect the portable installation at `.venv/pg-tools/pgsql/bin` or a `pg_ctl` on `PATH`.

```powershell
& ./.venv/Scripts/python.exe -m lab.m2_demo --pg-bin $env:AEGIS_PG_BIN --output runs/m2-demo
& ./.venv/Scripts/python.exe -m unittest discover -s tests -v
& ./.venv/Scripts/python.exe -m aegis.m2.recovery --recovery runs/m2-demo/clean --evidence runs/m2-demo/evidence --cut 3
```

Choose a fresh `--output` directory for each drill. It contains the stopped PostgreSQL cluster, independently exported evidence, Iceberg recovery snapshots, and one JSON report per scenario. The standalone recovery command needs only the evidence and recovery directories and can run after the drill exits. It exits with `0` for a verified point, `2` for a completed refusal or invalid candidate, and `3` for an incomplete search.

The [M2 completion report](docs/M2_COMPLETION.md) records observed results and the [M2 architecture and runbook](docs/M2_ARCHITECTURE.md) documents source schemas, evidence publication, trust boundaries and manual operations.

## Run the M3 Flink verification

Build the local Java processor with the [M3 setup commands](docs/M3_COMPLETION.md#reproduction-on-windows). Run the integration drill from the repository root using a fresh directory.

```powershell
& .venv/Scripts/python.exe -u -m lab.m3_verify --root runs/m3-verification
```

The drill writes invoices while PostgreSQL, Connect, Kafka and Flink are running. It compares the resulting Kafka records against offline audit evidence, then tests interruption and state restoration with controlled input in separate Kafka topics. The run directory contains `m3-results.json`, retained checkpoints, logs and the independent evidence store. [M3 completion report](docs/M3_COMPLETION.md)

## Run the M4A lakehouse drill

Install the [native Windows runtime and Java client](docs/M4A_CHECKPOINT.md#install-and-run-on-windows), then choose a fresh run directory.

```powershell
& .venv/Scripts/python.exe -u -m lab.m4a_verify verify --root runs/m4a-repeat
```

The drill appends real Parquet data in Python and Java, reads the exact Iceberg snapshots in both, and repeats the reads after stopping and restarting SeaweedFS. See the [M4A checkpoint](docs/M4A_CHECKPOINT.md) for the run evidence, resource measurements, and version 1 history schemas.

## Run the M4 streaming and recovery drills

Build the [M4 Flink writer and Java snapshot client](docs/M4_COMPLETION.md#reproduce-on-windows). Use fresh directories and run the drills sequentially.

```powershell
& .venv/Scripts/python.exe -u -m lab.m4b_verify --stage-source --source-root runs/m4-source-repeat --root runs/m4-staged-repeat
& .venv/Scripts/python.exe -u -m lab.m4b_continuous --root runs/m4-continuous-repeat
```

The staged drill uses real Kafka output from M3 and exercises restart, redelivery, partial commits, complete history verification and maintenance. The continuous drill verifies a small live PostgreSQL-to-Iceberg pipeline. The [completion report](docs/M4_COMPLETION.md) describes the exact recovery inputs and manual verification commands.

## Run the M3A CDC lab

Install the portable Java, Kafka and Debezium packages using the [M3A checkpoint](docs/M3A_CHECKPOINT.md#installation). Then run the verification against a fresh directory.

```powershell
& ./.venv/Scripts/python.exe -m lab.m3a_verify --root runs/m3a-verification
```

The verification starts real PostgreSQL, Kafka and Kafka Connect processes, exercises the pipeline and shuts down the lab. The [M3A runbook](docs/M3A_CHECKPOINT.md#reproduce-or-operate-the-lab) also covers starting and stopping an interactive lab.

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
