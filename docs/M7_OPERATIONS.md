# Windows-native operations

Run PowerShell from the repository root. Use 64-bit Python 3.13.7 and the repository's pinned Python packages. The approved native setup uses PostgreSQL 17.12, Temurin JDK 21.0.13.1+2, Kafka 4.1.1, Debezium 3.4.3.Final, Flink 2.1.3, Maven 3.9.11, Iceberg Java 1.12.0 and SeaweedFS 4.59. Python pins are in [requirements.txt](../requirements.txt) and [requirements-m3a.txt](../requirements-m3a.txt).

```powershell
python -m venv .venv
$aegisPython = '.venv/Scripts/python.exe'
& $aegisPython -m pip install -r requirements.txt -r requirements-m3a.txt
& $aegisPython -m pip check
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& $aegisPython lab/iceberg_restore_probe.py
```

Install the exact native archives and build the two Flink jobs and Iceberg clients using the approved instructions. The Windows lab checks PostgreSQL readiness with `pg_ctl`, waits for Kafka/Connect and Flink readiness in the applicable stages, and opens the catalog plus checks its S3 buckets before scanning. Run stages serially because the loopback service ports are fixed. [PostgreSQL setup](M2_ARCHITECTURE.md#windows-setup-and-shutdown), [Kafka and Debezium setup](M3A_CHECKPOINT.md#installation), [Flink processor build](M3_COMPLETION.md#reproduction-on-windows), [SeaweedFS and Iceberg writer setup](M4_COMPLETION.md#reproduce-on-windows)

## Source, restore and verification

```powershell
$m5Root = 'runs/m5-m7-repro'
$m5Run = [guid]::NewGuid().ToString()
& $aegisPython -u -m lab.m5_demo demo --root $m5Root --run-id $m5Run --scenario all
& $aegisPython -u -m lab.m5_demo reopen --root $m5Root --run-id $m5Run --scenario partial
```

The M5 demo stages the synthetic PostgreSQL source, builds the primary history, copies snapshots and closes the Kafka capture before recovery assessment. The reopen command starts only the restored warehouse with bucket-scoped read credentials. Preparation stops before verification. The assessment child reads `verifier.json` and writes its report locally. Preserve this directory as private lab state. Only the isolated replay service needs writer credentials. The CLI reopens storage for checked reads with the verifier identity. Legacy manifests remain historical metadata. Use a fresh workspace, plan and explicit approval for schema 2. Read `bundles/partial/assessment.json` and confirm the selected cut and known gap. For a missing-proof assessment, repeat the reopen command with `--scenario missing-evidence` and expect exit 2 and `UNVERIFIABLE`. `--scenario interrupted` and `--max-candidates 1` demonstrate exit 3. [M5 reproduction and isolation](M5_COMPLETION.md#reproduce-on-windows)

## Replay, approve and roll back

The M6 runbook has the individual dry-run, interruption, retry, verify, approve, read and rollback commands. Production-like approval requires a person and a fresh verified report ID. The following measurement command uses scripted lab approval and prepared inputs. It exercises the same M6 verifier and ledger with a fresh workspace.

```powershell
& $aegisPython -m lab.m7_drill --m5-root $m5Root --m5-run-id $m5Run --workspace runs/m6-m7-repro --rollback
$measure = "runs/m7-$([guid]::NewGuid().ToString('N'))"
& $aegisPython -m lab.m7_history_comparison --m5-root $m5Root --m5-run-id $m5Run --output "$measure/native-cases.json"
& $aegisPython -m lab.m7_benchmark --output "$measure/results.json"
```

[M6 operator sequence](M6_COMPLETION.md#reproduce-on-windows), [benchmark procedures](M7_BENCHMARKS.md)

## Monitoring

Extract the verified Prometheus Windows AMD64 ZIP and Grafana OSS standalone Windows ZIP under ignored `.venv/monitoring`. Installed executables and persistent monitoring data stay local. Choose a fresh output directory for every stack invocation. The launcher binds exporter 9467, Prometheus 9097 and Grafana 3097 to loopback and configures Grafana's anonymous read-only Viewer for this lab. Publisher archives and checksums are in the installation section below.

```powershell
$prom = (Resolve-Path .venv/monitoring/prometheus-3.17.0.windows-amd64/prometheus.exe).Path
$grafana = (Resolve-Path .venv/monitoring/grafana-v12.1.0).Path
& $aegisPython -m lab.m7_monitor_stack serve --m5-root $m5Root --workspace runs/m6-m7-repro --output runs/m7-monitor-local --prometheus $prom --grafana $grafana
```

Open the provisioned dashboard and use another PowerShell window to query `Invoke-WebRequest http://127.0.0.1:9467/metrics`. Run the same launcher with `validate` instead of `serve`, a fresh `--workspace runs/m6-m7-monitor`, a fresh `--output runs/m7-monitor-validation` and `--m5-run-id $m5Run` to check provisioning, the queries, checked-read approval and rollback. [Local dashboard](http://127.0.0.1:3097/d/aegis-operations)

Read detailed reports at `<m5-root>/bundles/partial/assessment.json`, `<m5-root>/bundles/missing-evidence/assessment.json` and `<workspace>/report-*.json`. `<workspace>/timed-drill.json` records the measured drill. The dashboard shows separate verified and active cuts and the held release state. Artifact age is measured from M5 report file time, replay report time or activation time. Orange begins at 300 seconds. An older result remains historical even when the scrape is healthy.

| Metrics (`aegis_` prefix) | Units and provenance |
| --- | --- |
| `source_evidence_cut`, `verified_cut` | Committed sequence. Validated M5 audit frontier and last recorded independently verified M5/M6 cut. |
| `table_committed_cut` | Committed sequence by fixed role. Contiguous observations in the exact verified pins. A provisional partial commit without a verified pin may go unreported. |
| `recovery_gap_transactions` | Count. Attested M5 source head minus scoped verified cut, when both are known. |
| `candidate_search_seconds`, `verification_seconds`, `recovery_execution_seconds` | Seconds. M5 search includes the frontier and advice checks and shares the M5 verification timer. M6 report timers include the independent post-repair check in execution. |
| `verification_reports`, `refusals`, `replay_attempts` | Retained artifact counts by bounded verdict, reason or attempt state. |
| `dead_letters` | Count by fixed capture channel from verified capture window offsets. |
| `pending_transactions_available` | Availability flag. The offline repair has no live Flink keyed-state observation. A pending count is unknown. |
| `sink_commit_timestamp_seconds` | Unix seconds. Exact snapshot timestamps read from repaired catalog metadata by the native drill. Emitted only for the matching verified report. Live Flink writer commit time is unavailable in this collector. |
| `active_manifest_cut`, `business_release_held` | Approved read pointer from a read-only SQLite transaction and observed held state from reports. |
| `observation_timestamp_seconds`, `collection_timestamp_seconds`, `assessment_available`, `ledger_available` | UTC Unix seconds and availability flags. Collection time refreshes every scrape. |

This single-scope collector reads the configured files and ledger at each one-second local scrape. The primary assessment establishes the metric scope. The secondary assessment supplies refusal counts. Metrics are gauges, including retained counts that can reset if the scope or artifacts change. Absent measurements have no series. Zero counts occur only when the scoped observations support them. No request can execute verification, approve or mutate AEGIS state.

### Monitoring archives

| Runtime | Official archive | Windows AMD64 SHA-256 |
| --- | --- | --- |
| Prometheus 3.17.0 | [ZIP](https://github.com/prometheus/prometheus/releases/download/v3.17.0/prometheus-3.17.0.windows-amd64.zip) | `855e5b8faef5b332da9ee49dd18cb14eaa8e215cdccf0a7e54c3f24cec39f3d9` |
| Grafana OSS 12.1.0 | [ZIP](https://dl.grafana.com/oss/release/grafana-12.1.0.windows-amd64.zip) | `507ca9e04233a3853f9e31a2a89ffa627803db7be470e629f48bc93f0056dcde` |

Compare each archive with `Get-FileHash -LiteralPath <archive> -Algorithm SHA256` before using `Expand-Archive`. [Prometheus downloads](https://prometheus.io/download/), [Grafana OSS downloads](https://grafana.com/grafana/download/12.1.0?edition=oss&platform=windows), [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/)

## Regression and service shutdown

GitHub Actions run [52493303344](https://github.com/saeed4mer/AEGIS/actions/runs/52493303344/job/162396627989) passed PostgreSQL version checks and the Iceberg probe. The regression step failed when `initdb` could not read `.bootstrap-password` in the private cluster directory. On an elevated Windows runner, that directory can be owned by Administrators, whose group permissions PostgreSQL disables when it restarts under a restricted token. The launcher now grants the current user SID inheritable Modify access on each newly created cluster directory. SCRAM authentication and the five explicit native integration skips still apply.

Local Windows validation passed the original Iceberg probe, the portable suite with 62 passes and five skips, and the five benchmark and monitoring checks. A separate PostgreSQL bootstrap confirmed that the password file inherited the current user's grant and that SCRAM rejected an incorrect password. Hosted validation of the ACL change is pending.

```powershell
& $aegisPython -m unittest discover -s tests -v
$env:AEGIS_M5_INTEGRATION_ROOT = (Resolve-Path $m5Root).Path
# Set AEGIS_M6_REDRIVE_ROOT to the artifacts path returned by lab.m6_redrive.
& $aegisPython -m unittest discover -s tests -v
```

The first run includes real local PostgreSQL and Iceberg, with five M5/M6 fixtures skipped when their two environment variables are absent. Generate the redrive with the command in the M6 runbook and set both environment variables to run all regressions. CI provisions PostgreSQL and runs the original probe plus the suite. The full Kafka, Connect, Flink and SeaweedFS native drills are explicit local checks. [M6 redrive setup](M6_COMPLETION.md#reproduce-on-windows)

Exit interactive native `serve` commands with Enter as directed by their CLI and stop the M7 monitor with Ctrl+C. The context-managed drills stop their dedicated processes even on failure. Confirm fixed loopback ports are free before rerunning. If the sandbox's Java directory-writability check fails, reuse the same approved runtimes in the ordinary Windows user session with a fresh run directory. If the probe fails to open local Iceberg files, check that `TMP` and `TEMP` point to the repository drive. If the wrong M5 UUID or a foreign snapshot path is rejected, use the original marker and inventory from the same run.

Retain every approved run and its proof. Clean up only explicitly named, disposable directories created under `runs/` after confirming their services are stopped and recording any results. Do not remove the whole `runs/` tree or the existing `m5-full-03` and `m6-native-01` evidence.
