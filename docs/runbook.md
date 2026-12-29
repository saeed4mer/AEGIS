# Windows-native operations runbook

Run PowerShell from the repository root. Use 64-bit Python 3.13.7. Native tools were tested on Windows 11 with PostgreSQL 17.12, Temurin JDK 21.0.13.1+2, Kafka 4.1.1, Debezium 3.4.3.Final, Flink 2.1.3, Maven 3.9.11, Iceberg Java 1.12.0 and SeaweedFS 4.59. Run native stages serially because they share fixed loopback ports. Keep the runtime installations, generated service credentials, logs and recovery state under the ignored .venv and runs directories.

## Portable regression

The [lightweight README setup](../README.md#run-on-windows) runs the original probe and the mixed snapshot demo without distributed services. For the portable regression suite, install both pinned dependency files and set AEGIS_PG_BIN to the directory containing PostgreSQL's initdb, pg_ctl and postgres. The [PostgreSQL setup](M2_ARCHITECTURE.md#windows-setup-and-shutdown) and [CI setup step](../.github/workflows/quality.yml) provide the tested Windows archive and checksum.

```powershell
$aegisPython = '.venv/Scripts/python.exe'
& $aegisPython -m pip install -r requirements.txt -r requirements-m3a.txt
& $aegisPython -m pip check
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
# Set this to your installed PostgreSQL bin directory.
$env:AEGIS_PG_BIN = (Resolve-Path .venv/pg-tools/pgsql/bin).Path
& $aegisPython -m unittest discover -s tests -v
```

With AEGIS_M5_INTEGRATION_ROOT and AEGIS_M6_REDRIVE_ROOT unset, five native fixture methods skip. For full local verification, generate the all-scenario restore and genuine redrive artifacts, then set both variables to their corresponding local directories. The independent run also used unittest discover with the pattern native_permissions.py. [Native regression and permissions evidence](FINAL_REAUDIT.md#6-complete-regression-results) · [Successful hosted run](https://github.com/saeed4mer/AEGIS/actions/runs/52539074055/job/162551851603)

## Native services and builds

| Step | Tested installation and readiness procedures |
| --- | --- |
| PostgreSQL | [Native installation, source and auditor accounts, startup and shutdown](M2_ARCHITECTURE.md#windows-setup-and-shutdown) |
| Kafka and Debezium | [JDK, broker and Connect installation](M3A_CHECKPOINT.md#installation), [CDC operation and verification](M3A_CHECKPOINT.md#reproduce-or-operate-the-lab) |
| Flink assembly | [Maven/classpath build, verification and checkpoint restore](M3_COMPLETION.md#reproduction-on-windows) |
| SeaweedFS and Iceberg writer | [Native storage and Java client](M4A_CHECKPOINT.md#install-and-run-on-windows), [Flink writer build and verification](M4_COMPLETION.md#reproduce-on-windows) |

## Restore and assess

Use a fresh run directory and UUID. The drill stages the source and its exported evidence, retains a closed Kafka capture, and copies the exact Iceberg snapshots into a separate SeaweedFS instance. The primary is offline during recovery assessment. The reopen command starts the restored warehouse and reassesses a specified case using scoped read credentials.

```powershell
$fixture = [guid]::NewGuid().ToString('N')
$m5Root = "runs/m5-$fixture"
$m5Run = [guid]::NewGuid().ToString()
& $aegisPython -u -m lab.m5_demo demo --root $m5Root --run-id $m5Run --scenario all
& $aegisPython -u -m lab.m5_demo reopen --root $m5Root --run-id $m5Run --scenario partial
```

Inspect bundles/partial/assessment.json for the invalid cut 4 and selected cut 2. The all-scenario run also records the missing-evidence refusal in bundles/missing-evidence/assessment.json. The [M5 runbook](M5_COMPLETION.md#reproduce-on-windows) explains verdicts, nonzero exit codes, recovery-only reopening and evidence locations.

## Replay, approve and roll back

Follow the [M6 operator sequence](M6_COMPLETION.md#reproduce-on-windows) for a dry run, interruption and retry, independent verification, approval, checked read, rollback and Flink redrive. Use a fresh workspace and a newly verified report for schema-2 approval. Use read-active to open a checked read. A raw manifest pointer is metadata.

The following native drill uses the prepared partial restore and scripted lab approval. It performs verification, a repaired checked read and rollback, and leaves reports and a ledger for monitoring. Use the individual M6 commands to demonstrate the injected interruption.

```powershell
$replayWorkspace = "runs/m6-$fixture"
& $aegisPython -m lab.m7_drill --m5-root $m5Root --m5-run-id $m5Run --workspace $replayWorkspace --rollback
```

[Historical measurement scope](benchmarks.md#prepared-recovery-observations) · [Timing and benchmark commands](M7_OPERATIONS.md#replay-approve-and-roll-back)

## Monitoring

Install the [checksum-pinned Windows archives](M7_OPERATIONS.md#monitoring-archives) for Prometheus 3.17.0 and Grafana OSS 12.1.0 under .venv/monitoring. Use a fresh monitoring directory. The launcher binds to loopback and provisions the Grafana dashboard with an anonymous Viewer.

```powershell
$prometheus = (Resolve-Path .venv/monitoring/prometheus-3.17.0.windows-amd64/prometheus.exe).Path
$grafana = (Resolve-Path .venv/monitoring/grafana-v12.1.0).Path
$monitorRoot = "runs/monitor-$([guid]::NewGuid().ToString('N'))"
& $aegisPython -m lab.m7_monitor_stack serve --m5-root $m5Root --workspace $replayWorkspace --output $monitorRoot --prometheus $prometheus --grafana $grafana
```

After the launcher prints the dashboard URL, open the [local dashboard](http://127.0.0.1:3097/d/aegis-operations) and wait for a scrape. For dashboard captures, use Grafana's kiosk view or capture only the page content. Show **Independent source evidence**, **Verified and active read cuts**, **Per-table verified progress**, and **Known unrecovered transactions**. After the successful repair and rollback, compare verified cut 4 with active cut 2. Capture **Business release** and **Verifications and refusals** as well. The missing-evidence report contributes a refusal if the all-scenario fixture is present. Confirm the displayed values with a separate PowerShell window before saving the captures.

```powershell
(Invoke-WebRequest http://127.0.0.1:9467/metrics).Content -split "\n" |
    Select-String '^aegis_(source_evidence_cut|verified_cut|active_manifest_cut|table_committed_cut|recovery_gap_transactions|business_release_held|refusals)(\{| )'
```

The recovery gap describes the verified frontier. An older active read can coexist with a zero gap after rollback. Artifact age is separate from scrape health, and the offline exporter has no live Flink pending-transaction count. See the [metric definitions and availability rules](M7_OPERATIONS.md#monitoring) and the [retained Grafana query validation](../benchmarks/results/monitor-validation.json). Keep report paths, credentials and terminal output out of published captures. Press Ctrl+C in the launcher terminal to stop the three monitoring services.

For a fresh end-to-end monitoring validation, use the same command with validate in place of serve, pass --m5-run-id with the original UUID, and use fresh replay and monitoring directories. This runs the native drill during scraping and checks the Grafana proxy queries and activation history.
