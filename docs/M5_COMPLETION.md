# Project AEGIS | M5 disaster recovery laboratory

The AEGIS master conversation approved M5 and accepted the end-to-end disaster recovery verification MVP. The clean control independently verified restored cut 4 with the primary offline. Eight scenarios rejected cut 4 and verified cut 2. Missing or damaged audit evidence and an unresolved upstream dead letter prevented certification. The interrupted search returned `SEARCH_INCOMPLETE`. Every report held release.

## Architecture and trust boundary

One drill creates a dedicated PostgreSQL, Kafka and Kafka Connect lab. Debezium reads the committed business rows, and the M3 Flink processor separates the initial snapshot from live transactions. A separate auditor exports the PostgreSQL outbox through the existing M2 exporter. At the end of this stage the source writers, PostgreSQL, Connect, M3 Flink and Kafka stop. The native Kafka broker then reopens the retained topics. The M4 Flink writer consumes their original keys and values in a dedicated namespace and commits three real Iceberg history tables. The source database and Connect stay stopped during that stage.

The Iceberg writer stops after the lab pins cuts 2 and 4 and closes the Kafka input and conflict ranges. The broker shuts down, and two SeaweedFS processes overlap just long enough to prepare recovery snapshots. Primary catalog and S3 use loopback ports 18181 and 18333. Recovery catalog and S3 use 22181 and 22333 with separate credentials, a run-specific bucket and a separate data directory. Primary storage shuts down after preparation. Recovery storage remains active while each scenario runs in a fresh Python process. The verifier checks that all primary TCP ports refuse connections, the tracked Flink JVMs have exited, the recovery catalog exposes the expected run namespaces, and a primary Parquet path cannot be read through the recovery gateway. It uses only recovery catalog credentials and the prepared evidence files. All services stop when the drill exits. The primary cluster, Kafka log, checkpoints and Iceberg objects remain available for later inspection.

This local isolation models a failure boundary. Both warehouses and the independent audit export still depend on the same laptop and its OS and disk. The lab trusts its operator and the locally sealed preparation inventory. File digests detect damage relative to that inventory. They provide no protection against an operator or host compromise that can rewrite the inventory and every copy. The service and reference checks constrain verifier access to the recovery warehouse through its normal Iceberg and S3 paths.

## Exact copies and evidence

The copy reads each pinned source snapshot with its snapshot schema and writes all its rows into a fresh Iceberg table on the recovery warehouse. Iceberg assigns new table UUIDs, snapshot IDs and object paths. Each mapping retains the primary table and snapshot identifiers, metadata and Parquet locations, observed sequence coverage, schema and original Flink job, operator, committed checkpoint and consumer-group metadata. A recovery snapshot property binds the recovery run, source/run scope, cut and original pin. The verifier reads that binding and checks the original writer group and topic against the retained Kafka capture. The restore step records order-independent row digests and counts for the original and copied records. It checks the new metadata JSON files, manifest lists, manifests and Parquet contents and records their sizes and digests. The restore reader checks object locations before following each manifest reference and rechecks the sealed object and record digests before invoking the M4 verifier.

An assessment uses copies of the validated M2 manifests and their exact outbox payloads. Each scenario also retains a sealed closed Kafka capture with baseline, live, upstream dead-letter and writer quarantine ranges, including the exclusive offsets and writer group offsets. Capture identity stays bound to the original run. The verifier takes expected invoice IDs, revision IDs, amounts and line positions from the independent outbox. It uses the M4 checks for the real Iceberg schema, record identity, monetary consistency, historical coverage, Kafka agreement and unresolved conflicts. A checkpoint is evidence of processing progress. Each table still has to prove its own share of the candidate's committed source cut.

The logical copy keeps the selected records and schema and gives each cut a disposable namespace. This trades extra small copies for clear isolation, easy fault injection and exact source-to-restore mappings. A physical replication implementation would also need to replicate or rewrite the Iceberg metadata graph and preserve a consistent recovery inventory. At ten times the workload, the full Arrow materialization and row-order-independent digests drive memory and scan costs, while extra candidate copies increase storage and manifest work. Batched snapshot scans, bounded digest computation and snapshot retention become important. Single-partition capture and fixture-specific fault targets keep this laboratory small.

## Fault controller

The command requires a canonical recovery UUID and a fresh, direct `runs/m5-<name>` directory. The marker binds that directory to the run and bucket. Read and fault paths must remain inside the run, and object mutations must refer to validated objects in the specified disposable namespace. Each scenario emits `fault-log.json` with its operation and target. The controller uses source sequence 2 for a historical omission because sequence 4 supersedes it.

| Scenario | Reproducible fault |
| --- | --- |
| `clean` | Restore both complete candidate cuts. |
| `partial` | Restore cut 4 headers and lines with cut 2 tax. |
| `missing-revision` | Omit all physical rows for sequence 2 from the newest copy. |
| `duplicate` | Repeat the sequence 3 header under the same stable key. |
| `conflicting-row` | Add a second sequence 3 header with a different amount under the same stable key. |
| `wrong-invoices` | Swap invoice IDs 202 and 303 in every table. Both invoices still balance internally. |
| `missing-evidence` | Remove the scenario's copied audit manifest. |
| `damaged-evidence` | Damage the scenario's copied audit payload and retain its original manifest. |
| `missing-object` | Remove one verified Parquet object from the scenario's newest recovery copy. |
| `writer-conflict` | Feed a changed sequence 3 message to the restored Flink writer and retain its actual quarantine output. |
| `upstream-conflict` | Preserve a real M3 Flink dead letter with unclear sequence scope. An all-scenario run retains the earlier writer conflict in the same closed capture. |
| `interrupted` | Evaluate the partial latest cut with a one-candidate limit. |
| `reference-leak` | Commit a primary Parquet reference to a dedicated recovery table's manifest. The verifier guards the path before opening any Parquet. |

## Assessment contract

The verifier searches newest to oldest. A disagreeing readable candidate is `INVALID`. A candidate lacking proof or a readable, trustworthy snapshot is `UNVERIFIABLE`. The first independently verified candidate is `VERIFIED`. The report returns `SEARCH_INCOMPLETE` when the verifier cannot complete its search, and retains the attempts it completed. The CLI prints reasons, the selected cut and an operator recommendation. The JSON records the available mappings, exact evaluated snapshot IDs and checks, affected sequences and invoices, independent coverage, outage observations and timings. All verdicts carry `release_status: HELD`.

The advice identifies the committed sequence range after a selected prefix when a source head is established. This range describes the state selected for recovery. Individual findings identify rows proven missing in evaluated candidates. Other transactions beyond the selected prefix may exist in rejected copies. When the source head is unknown, the report leaves transaction loss unspecified and records where the unknown tail begins. It checks whether the validated audit and closed Kafka ranges required for the advisory plan are available through the source head, including any unresolved conflicts. Replay and business release remain operator decisions outside this drill. Observed assessment and drill durations describe this fixture and laptop.

## Reproduce on Windows

Use the existing [M4 runtime and Java builds](M4_COMPLETION.md#reproduce-on-windows) from PowerShell at the repository root. The native runtime uses the M4 versions of PostgreSQL, Kafka, Debezium, Flink, Iceberg and SeaweedFS. Choose a fresh run directory. Close other dedicated AEGIS service runs first so the known primary and recovery ports are free.

```powershell
$m5Run = [guid]::NewGuid().ToString()
& .venv/Scripts/python.exe -u -m lab.m5_demo demo --root runs/m5-repeat --run-id $m5Run --scenario all
$env:AEGIS_M5_INTEGRATION_ROOT = (Resolve-Path runs/m5-repeat).Path
& .venv/Scripts/python.exe -m unittest discover -s tests -v
```

Use a single scenario name to run a smaller drill. After shutdown, reassess by reopening only the recovery service. `reopen` returns 0 for a verified cut, 2 for a completed refusal or invalid history, and 3 for an incomplete search. The demo command runs the scenario harness and writes each assessment even when the intended outcome is refusal.

```powershell
& .venv/Scripts/python.exe -u -m lab.m5_demo reopen --root runs/m5-repeat --run-id $m5Run --scenario partial
```

Wait for the CLI to print its shutdown confirmation. It shuts down the services it started and preserves run files for review. Retain `prepared.json`, `outage.json`, the closed captures, the M2 evidence and the two storage directories when preserving a run. `observed.json` records Windows working-set samples, shutdown status and the measured file sizes.

To inspect the retained primary after the drill, use `lab.m4a_verify serve --root runs/m5-repeat/primary-warehouse` for its catalog and S3 gateway, or `lab.aegis_cdc serve --root runs/m5-repeat/source` for the dedicated source services. Each command runs in its own PowerShell window with the same venv interpreter. Press Enter in that window to shut it down before reassessing recovery.

## Native integration results

The 28 December 2026 run at `runs/m5-full-03` used recovery UUID `20f4c272-f5c0-48d0-b4ad-df2e07461102`, source UUID `360b8992-6c64-428d-9247-989ad828d788`, and business run UUID `672b754d-9ff7-4843-9ae0-6ab61a5bd428`. The audit validated sequences 1–4. The clean capture closed at exclusive offsets 4 for baseline and 3 for live revisions, with both writer group offsets at their respective ends and zero entries in either conflict channel. The writer conflict drill restored the previous completed Flink checkpoint and retained the resulting quarantine entry. The upstream drill retained the actual M3 dead letter alongside that writer conflict.

| Cut | Table | Original snapshot ID | Restored snapshot ID | Rows |
| ---: | --- | --- | --- | ---: |
| 2 | Headers | `4982847095747767820` | `8015981919639217687` | 2 |
| 2 | Lines | `4325276389224053340` | `3432912406880981312` | 4 |
| 2 | Tax | `1414688621673462071` | `2099036356097740178` | 2 |
| 4 | Headers | `197210753995295592` | `5053598134404955465` | 4 |
| 4 | Lines | `895078710761996438` | `7595346888521523491` | 9 |
| 4 | Tax | `1573963152042861924` | `6185628140885670020` | 4 |

Each clean restored table verified five referenced objects including its metadata, manifest list, manifest and Parquet contents. The verifier recorded connection refusals on PostgreSQL 53535, Kafka 53536, Kafka controller 53537, Connect 53538, primary catalog 18181 and primary S3 18333. The tracked Flink JVMs had exited. The distinct recovery endpoints remained usable, but recovery credentials could not read the sampled primary Parquet path. The foreign-reference drill inserted a real primary Parquet pointer into the manifest of a disposable recovery table. The verifier rejected the path at the reference guard. Both SeaweedFS processes exited with code 0 after their respective shutdowns.

| Scenario | Cut 4 verdict | Selected cut | Assessment verdict | Main finding |
| --- | --- | ---: | --- | --- |
| Clean | VERIFIED | 4 | VERIFIED | Complete independently verified history |
| Partial | INVALID | 2 | VERIFIED | Tax history for sequences 3 and 4 missing |
| Missing revision | INVALID | 2 | VERIFIED | Superseded sequence 2 missing from all three tables |
| Duplicate | INVALID | 2 | VERIFIED | Duplicate sequence 3 header |
| Conflicting row | INVALID | 2 | VERIFIED | Duplicate header key with a different amount |
| Wrong invoices | INVALID | 2 | VERIFIED | Invoice assignments disagree with audit identities |
| Missing evidence | UNVERIFIABLE | — | UNVERIFIABLE | No published audit prefix |
| Damaged evidence | UNVERIFIABLE | — | UNVERIFIABLE | Audit checksum mismatch |
| Missing object | UNVERIFIABLE | 2 | VERIFIED | The pinned Parquet object was absent |
| Writer conflict | INVALID | 2 | VERIFIED | Kafka disagrees with M2 at sequence 3 and quarantine confirms the conflict |
| Upstream conflict | UNVERIFIABLE | — | UNVERIFIABLE | The upstream dead letter has unresolved scope |
| Interrupted | INVALID | — | SEARCH_INCOMPLETE | Candidate limit reached before reading cut 2 |
| Reference leak | UNVERIFIABLE | 2 | VERIFIED | A manifest referenced the primary bucket |

The partial assessment identified sequences 3–4 between the selected prefix and the known head, with both independent audit and usable Kafka inputs retained through cut 4. The missing tax rows affected invoices 303 and 202. The advisory plan held release and did not replay transactions. The complete per-scenario assessments, capture boundaries, inventory mappings, fault logs and isolation observations are under `runs/m5-full-03`.

The full drill took 243.69 seconds. The source stage took 73.79 seconds, the history writer and Kafka fault stage 79.84 seconds, recovery preparation 19.91 seconds, and final primary shutdown 2.58 seconds. The clean assessment took 3.02 seconds including isolation checks, with 0.44 seconds recorded for the verification step. The source-stage samples were 458.5 MiB for Connect, 215.1 MiB for Kafka, 132.3 MiB across PostgreSQL processes, and 232.1 MiB for the M3 JVM. The history-stage samples were 207.0 MiB for Kafka, 410.1 MiB for the M4 JVM, and 89.3 MiB for primary SeaweedFS. The recovery SeaweedFS sample was 97.3 MiB. The primary and recovery SeaweedFS directories measured 386,943 and 1,298,573 bytes by file length, and the history checkpoints used 253,855 bytes. Working sets are spot measurements and can count shared pages twice.

The Codex Windows sandbox caused Java's directory writability check to fail during Flink startup despite successful file creation in the same directory. The native integration used the ordinary Windows user environment. The failed startup and the successful retry are retained under the ignored run directories.

## Regression evidence

The pre-change baseline passed all 29 approved tests in 126.079 seconds. After M5, all 40 tests passed in 127.061 seconds, including 29 approved regressions and 11 new tests. The native tests assert all 13 scenario outcomes and found zero unsafe recovery approvals. The original standalone probe exercised all 216 combinations with zero incorrect choices. Its SHA-256 remains `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`. `pip check` reported no broken requirements. The full test and probe logs are `runs/m5-full-03/regression.log` and `runs/m5-full-03/probe.log`.

The recovery-only reopen reproduced the partial report after the drill had shut down, including the same snapshot selection and missing rows. Comparing the two JSON reports after excluding measured times and the verifier PID found no differences. The existing M4A interoperability regression also reopened two pinned snapshots on each of two Iceberg tables in Java and Python across a SeaweedFS restart. Its results are in `runs/m5-m4a-regression-native/m4a-results.json`.

Milestone finalization reran the standalone probe and passed all 40 tests in 130.076 seconds. With only recovery storage running, all 13 assessments matched the saved reports after excluding timings and the verifier PID. The recovery service shut down cleanly. The Git audit reviewed paths and historical file contents for credentials and runtime artifacts and found none tracked.
