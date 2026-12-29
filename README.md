# Project AEGIS

**Project accepted — PASS WITH LIMITATIONS (93/100).** The [independent re-audit](docs/FINAL_REAUDIT.md) closed all eight findings from the [original audit](docs/FINAL_TECHNICAL_AUDIT.md) after [remediation](docs/AUDIT_REMEDIATION.md). The independently audited implementation is `5d25ff430ae9b541d20d9a1f3d5b9792fb228b34`.

Acceptance covers a local recovery lab using synthetic data. **Business release remains HELD.** For legacy selections, use a fresh recovery workspace, verify the target again and obtain explicit approval for a schema-2 read-only manifest.

A UAE-inspired synthetic invoice warehouse can come back with matching row counts and totals while the wrong amounts are assigned to individual invoices. In the original experiment, all 216 Iceberg restore combinations passed the aggregate checks and 210 contained invoice-level inconsistencies. The V6/V5/V6 restore preserved AED 1,050,525.00 while 999 of 1,000 invoices failed reconciliation. The recovery search chose V5 and selected the correct fallback in all 216 combinations.

AEGIS follows PostgreSQL revisions through Debezium, Kafka and Flink to append-only Iceberg tables served by native SeaweedFS. A separate auditor account exports sealed PostgreSQL outbox evidence. The recovery verifier uses that evidence to select the newest provable prefix across exact Iceberg snapshots. The M6 writer replays a proven gap from a closed Kafka capture into a separate warehouse and verifies the full result before an operator may activate or roll back a versioned read-only manifest. Business release stays held. The financial rules are synthetic and provide no regulatory certification.

In the historical M7 comparison at `2759a01`, independent evidence accepted zero of six known invalid candidates at each scale. Median clean verification was 63.8 ms at 1,000 invoices and 480.7 ms at 10,000. The 100,000-invoice scale was left unmeasured because of the laptop's available memory.

- [Architecture and trust boundaries](docs/M7_ARCHITECTURE.md), [architecture decisions](docs/M7_ADRS.md)
- [Windows prerequisites, quick start and monitoring](docs/M7_OPERATIONS.md)
- [Benchmark results and methodology](docs/M7_BENCHMARKS.md), [three-minute demo](docs/M7_DEMO.md)
- [M7 review report and integration coverage](docs/M7_COMPLETION.md)

Quickest reproduction after installing the pinned requirements in the local Python 3.13.7 environment.

```powershell
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& .venv/Scripts/python.exe lab/iceberg_restore_probe.py
& .venv/Scripts/python.exe -m aegis mixed
$benchmark = "runs/m7-$([guid]::NewGuid().ToString('N'))"
& .venv/Scripts/python.exe -m lab.m7_benchmark --output "$benchmark/results.json"
```

[GitHub Actions passed on the audited commit](https://github.com/saeed4mer/AEGIS/actions/runs/52539074055/job/162551851603). The hosted workflow ran the original probe, portable tests including PostgreSQL, and artifact and configuration checks. It explicitly skips five native integration tests. The independent local run passed all 67 regression tests with no skips, plus a separate native permissions test.

The full native Kafka, Flink, Iceberg and recovery drills run separately. The three storage instances share a single laptop and disk. Verification depends on retained evidence, closed input boundaries and access to the exact pinned snapshot objects. Loss of that host, missing proof and expired snapshots remain limits on recovery.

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
