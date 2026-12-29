# Project AEGIS | Milestone 7 review report

M7 adds deterministic measurement, a timed native recovery drill, loopback monitoring, a quality workflow and an operations handoff. The production verification and publication paths remain those approved through M6. Review and acceptance remain with the AEGIS master conversation.

## Repository and implementation

The starting branch was clean `main`, tracking the locally known `origin/main` at `f259470c69c16bd0b19f5c4cd97e99773ad97af8`. The existing `m6-complete` tag resolves to that commit. The reviewed Git history also contains `m0-complete` through `m5-complete`. The original probe SHA-256 is `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`.

| Paths | Changes |
| --- | --- |
| `lab/m7_benchmark.py`, `lab/m7_publish_benchmarks.py` | Exact-snapshot three-policy benchmark and sanitized result export |
| `lab/m7_history_comparison.py`, `lab/m7_drill.py` | Native historical correctness comparison and timed M6-based read recovery |
| `lab/m7_monitor.py`, `lab/m7_monitor_stack.py`, `monitoring/` | Loopback metrics, Prometheus config, one Grafana provisioned dashboard and validation |
| `benchmarks/config.json`, `benchmarks/results/`, `.gitattributes` | Fixed seed, scales, objectives, measured evidence and LF preservation for Prometheus text |
| `.github/workflows/quality.yml`, `tests/test_m7.py` | Windows regression job, native scope boundaries and portable M7 gates |
| `README.md`, `PROJECT_STATUS.md`, `docs/M7_*.md` | Entry points, results, design decisions, Windows operations, demo and review report |

The monitor queries existing report and ledger data using read-only access. The benchmark alternatives have no route to release authorization. The implementation uses the approved native architecture and preserves the original probe and existing test entry points.

## Measured verifier result

```powershell
& .venv/Scripts/python.exe -m lab.m7_benchmark --config benchmarks/config.json --output runs/m7-benchmark/results.json
& .venv/Scripts/python.exe -m lab.m7_publish_benchmarks runs/m7-benchmark/results.json benchmarks/results
```

Seed 123. Ten scenarios per scale and policy, one warm-up and 30 measured repeats per combination. The local warehouse used real Iceberg metadata and Parquet. This track used the approved M1 exact-snapshot verifier. The native comparison separately exercised the approved M5 exact historical verifier. All 1,860 benchmark samples, detailed timing scopes and per-scenario distributions are retained. [Raw CSV](../benchmarks/results/samples.csv), [summary JSON](../benchmarks/results/summary.json), [methodology and chart](M7_BENCHMARKS.md)

| Policy | False accepts / 6 invalid | False rejects / 7 valid | Unverifiable / 14 | Incomplete / 10 searches | Unsafe with missing proof / 10 | Wrong selections / 10 | Stale selections / 10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A · Aggregate | 6 | 0 | 1 | 0 | 3 | 8 | 0 |
| B · Internal | 4 | 0 | 1 | 0 | 2 | 6 | 0 |
| C · Independent | 0 | 0 | 3 | 1 | 0 | 0 | 0 |

Counts are per scale and matched at both scales. The remaining declared candidate has unknown data truth. An explicit invalid verdict for known-valid data counts as false rejection. Unverifiable outcomes stay separate. A/B are benchmark baselines. Policy C's incomplete search is the expected budget interruption.

| Clean candidate | Aggregate median / p95 | Internal median / p95 | Independent median / p95 |
| --- | ---: | ---: | ---: |
| 1,000 invoices | 21.5 / 25.4 ms | 42.2 / 59.6 ms | 63.8 / 76.5 ms |
| 10,000 invoices | 21.8 / 42.8 ms | 219.4 / 559.8 ms | 480.7 / 1,110.9 ms |

The cumulative Python process peak working set was 118.6 MiB after 1,000 invoices and 152.0 MiB after 10,000. File lengths across all local fixture variants measured 482,886 bytes and 2,260,450 bytes, with 132 physical files including 24 Parquet files at either scale. Actual I/O bytes are unknown. Application scan caching was disabled and OS caching was uncontrolled. First attempts are retained as warm-ups. At 10,000 invoices, the clean independent verification median rose 7.5× while the median snapshot read rose from 21.0 ms to 23.1 ms. With about 0.81 GiB of physical memory available during the measurement window, the larger fixture and full repeated 100,000-invoice run were left unmeasured.

## Native recovery measurement

Use the existing all-scenario M5 run and a fresh workspace. The M5 root used for this report was `runs/m5-full-03`.

```powershell
$m5Root = 'runs/m5-full-03'
$m5Run = (Get-Content "$m5Root/recovery-run.json" -Raw | ConvertFrom-Json).recovery_run_id
& .venv/Scripts/python.exe -m lab.m7_history_comparison --m5-root $m5Root --m5-run-id $m5Run --output runs/m7-benchmark/native-cases.json
& .venv/Scripts/python.exe -m lab.m7_drill --m5-root $m5Root --m5-run-id $m5Run --workspace runs/m6-m7-timed --rollback
```

The objectives were 120 seconds to the first smoke-tested read and zero missing committed transactions after replay. They were recorded in the configuration before the attempts. The starting approved read opened at cut 2 in 31.90 seconds. Repair finished with cut 4 and zero missing transactions, and its approved read opened at 67.34 seconds. M6 execution took 5.58 seconds including a 0.90-second independent verification. Scripted approval took 1.65 seconds at the starting cut and 2.78 seconds at the repaired cut. Shutdown and rollback completed by 75.80 seconds. The earlier monitored attempt reached the starting read but held cut 4 after SeaweedFS refused a multipart upload. There is no human response-time or time-based RPO observation. [Standalone raw result](../benchmarks/results/native-recovery.json), [refused raw result](../benchmarks/results/native-recovery-refused.json)

The native comparison evaluated 14 declared cuts across seven search scenarios. Policy A accepted two of four known-invalid cuts, B accepted one and C accepted zero. A and B each made two selections without mandatory proof. C produced four candidate proof refusals and one expected incomplete search, and its selected cut matched the oracle in all seven scenarios. [Native case results](../benchmarks/results/native-cases.json)

The monitored rerun opened the verified cut 2 read in 32.53 seconds and the repaired cut 4 read in 73.13 seconds. Replayed execution took 8.91 seconds including 0.95 seconds of independent verification. Scripted approvals took 1.92 and 4.03 seconds. The final gap was zero. Across three measured attempts, two completed the repaired read and one remained unrecovered at cut 4. [Monitored raw result](../benchmarks/results/native-recovery-monitored.json)

## Prometheus and Grafana validation

Prometheus 3.17.0 scraped the loopback exporter every second. Grafana OSS 12.1.0 provisioned exactly one dashboard. Its datasource proxy returned all 19 panel queries. The retained M5 missing-proof report contributed one refusal, and the live M6 run contributed independently verified reports and changed the active cut from 2 to 4 and back to 2. The final scrape showed all three repaired table progress cuts and the latest verified cut at 4, active read cut 2, verified recovery gap zero and business release HELD. The pending Flink count was unavailable. Prometheus configuration and the retained exposition passed `promtool` validation.

The successful monitoring run is under `runs/m7-monitor-validation-04` and its full M6 workspace is `runs/m6-m7-monitored`. The Grafana OSS archive was checksum-verified. The earlier launch attempts exposed a missing Grafana data directory and a first-run provisioning timeout, which were fixed in the launcher. [Metric inventory and exact startup command](M7_OPERATIONS.md#monitoring), [pre-drill scrape](../benchmarks/results/monitor-before.prom), [post-drill scrape](../benchmarks/results/monitor-after.prom), [Grafana provisioning and query evidence](../benchmarks/results/monitor-validation.json)

Both monitoring services reported orderly shutdown. Prometheus data file lengths totalled 134,270,497 bytes across three files, including its 128 MiB WAL segment. The Grafana SQLite store was 1,171,456 bytes. These are file lengths from the local validation workspace.

## CI scope and validation

The Windows workflow runs on pushes and pull requests and supports a manual dispatch. It installs the pinned Python dependencies and checksum-verified PostgreSQL 17.12 binaries, verifies the original probe and runs all portable regressions and real local PostgreSQL tests. Five existing M5/M6 native test methods explicitly skip without their integration roots. The timed drills and full distributed setup remain local due to the Windows-native dependencies, dedicated services and fixture requirements. Workflow YAML, Python dependency checks and the workflow's regression steps were checked locally. No GitHub-hosted execution has occurred for this change. [Workflow](../.github/workflows/quality.yml), [native and portable test commands](M7_OPERATIONS.md#regression-and-service-shutdown)

The first M0–M6 baseline ran 50 test methods in 125.791 seconds, with 45 passed and five native integration methods explicitly skipped. Enabling both retained integration roots produced 50 passes, zero failures and zero skips in 277.072 seconds. The focused M7 run passed five tests in 5.562 seconds. The final probe again printed the 216/210 aggregate and invoice comparison, the 999 mismatches in V6/V5/V6, zero fallback errors, the altered batch refusal and the refusal without source evidence. `pip check` reported no broken requirements.

The CI PostgreSQL archive pin matched the retained local archive. The final run uses `AEGIS_M5_INTEGRATION_ROOT` for `runs/m5-full-03` and `AEGIS_M6_REDRIVE_ROOT` for the genuine retained Flink redrive in `runs/m6-native-01/redrive-25d034c5e260494280a2dc7a94a39a84`. The native replay test performs fresh SeaweedFS writes, interruption, retry, idempotency, proof refusal, publication and rollback. The full PostgreSQL-to-Flink pipeline and fresh Kafka redrive generation are separate local procedures. [M5 drill](M5_COMPLETION.md#reproduce-on-windows), [M6 drill](M6_COMPLETION.md#reproduce-on-windows)

The final suite passed all 55 tests in 237.555 seconds with zero skips and zero failures. The final logs are `runs/m7-final-probe.log`, `runs/m7-final-pip.log` and `runs/m7-final-regression.log`. The original probe hash remained unchanged. The M7 relative documentation links, workflow and monitoring YAML, benchmark JSON, and Prometheus configuration and exposition parsed locally.

## Remaining limits

- The 100,000-invoice scale is unmeasured and the smaller tests do not establish an enterprise capacity limit. The first-run measurements are not controlled cold-cache tests and there is no physical bytes-read measurement.
- The recovery drill begins with prepared copies and retained proof. There is no measured disaster copy time, human approval wait, time-based RPO, or host-loss recovery.
- The first multipart failure was held, and both split-session reruns succeeded. The precise cause of the denied upload was not independently established.
- The offline collector does not have a live Flink pending metric or independent evidence of a live writer's last commit. The reported commit time is the exact repaired Iceberg snapshot observation.
- The approved repository has no dbt integration. The implementation retains the existing Python and SQLite reconciliation path.

## Reproduction and audit handoff

- [Native architecture and storage boundaries](M7_ARCHITECTURE.md)
- [Decisions, failure conditions and 10× projections](M7_ADRS.md)
- [Windows services, benchmark, metrics inventory and operation](M7_OPERATIONS.md)
- [Three-minute demo and source-study handoff](M7_DEMO.md)

For independent audit, re-run the original probe hash comparison and native report fixture gates. Inspect oracle isolation, publication refusal, manifest activation atomicity and rollback revalidation. Review the benchmark's per-candidate denominators, data-versus-proof classifications and native timestamp gaps. Compare dashboard queries with the workspace ledger and verify that missing observations stay unavailable. Re-check tracked paths for runtime files and credentials before any public push.

## Review checklist

- [x] The original probe bytes and approved 216-combination results match the M0 baseline.
- [x] All 50 approved regression methods and five new M7 methods passed with the retained native fixtures enabled.
- [x] Three-policy comparison is reproducible. Timings, raw samples, denominators and resource limits are retained.
- [x] Independent evidence produced zero unsafe selections in both deterministic comparisons, including native historical prefixes.
- [x] Native objectives were fixed before timing. Two verified repairs and one refused repair are retained separately.
- [x] Loopback Prometheus scraped genuine outcomes. One Grafana dashboard was provisioned and verified through its datasource proxy.
- [x] CI scope, explicit skips, local validation and separate native checks are documented.
- [x] Architecture, decisions, runbook, demo and owner walkthrough match the approved implementation.
- [x] Runtime files and secrets stay ignored. Replay and publication semantics are preserved.

## Ending Git state and master handoff

The M7 changes are in a local commit on `main`, directly after the approved M6 commit. The working tree is clean. The owner retains GitHub push authority and the master conversation retains milestone acceptance and final audit authorization. Tags `m0-complete` through `m6-complete` retain their original object IDs. `m7-complete` is reserved for master acceptance.

> M7 implementation is ready for master review. All 55 local tests passed with no skips, and the unchanged Iceberg probe reproduced its approved results. Independent evidence had zero unsafe selections at 1,000 and 10,000 invoices and across seven native historical scenarios. Two successful native drills closed the proven gap from two transactions to zero, with approved repaired reads in 67.34 and 73.13 seconds. One earlier repair was refused and is retained in the evidence. Prometheus and one provisioned Grafana dashboard validated live cut activation and rollback. Business release remains HELD. See `docs/M7_COMPLETION.md` for the raw results, known limits and audit checks. The local commit awaits master sign-off and the owner's GitHub push.
