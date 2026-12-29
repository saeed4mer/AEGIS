# Project AEGIS | M6 controlled recovery and replay

M6 extends the approved M5 assessment into an executable recovery plan. The native drill selected cut 2 from the partial M5 restore, replayed committed sequences 3 and 4, and independently verified all four revisions. A second execution produced the same physical snapshots and logical history with zero table commits. The dedicated Flink drill recovered the transaction quarantined for a missing line and preserved both the expired transaction and a subsequent conflicting delivery.

## Recovery plan and retained inputs

The planner reopens the M5 recovery warehouse, checks the recorded primary outage, and validates the sealed bundle and Kafka capture. It reruns the newest-to-oldest search and requires the independently verified result to match the saved selection. The plan records the three exact starting pins, source and business run, recovery run, target head, inclusive replay range, destination, contract versions, expected revision and record identities, and the M2 evidence references. A canonical JSON digest identifies the plan. Execution regenerates the plan from its inputs and compares it with the saved document. Dry-run planning produces this document without opening or writing the M6 Iceberg warehouse.

The source head in this fixture comes from the final validated M2 export after synthetic writes stopped, as recorded in the sealed M5 inventory. The write payload comes from the closed M5 Kafka revision capture. M5 had republished the original M3 keys and values into its dedicated history writer topics. The plan binds that capture digest and records its topic, partition, offsets, stable business identity, XID, WAL bounds and payload digest. The planner checks each live envelope against the version 1 transport contract, financial arithmetic, sequence and WAL order, duplicate consistency and the independent audit. Exact redeliveries retain their offsets and represent one revision. Missing inputs, incompatible payloads, conflicting deliveries and unresolved DLQ scope hold execution. An unknown head leaves the replay interval unset. Recovery rejects a range that would require snapshot events beyond the verified start.

## Isolated writes and durable reconciliation

The original recovery warehouse runs on loopback catalog port 22181 and S3 port 22333. M6 writes to another SeaweedFS directory and bucket using catalog port 26181 and S3 port 26333. A plan owns a distinct Iceberg namespace containing the established three history tables. The Python writer copies the full rows of the exact verified prefix, then appends each retained revision in sequence. It records its own writer identity, plan digest and write-unit binding in each snapshot. The starting pin retains the original Flink provenance through the M5 mapping. M6 snapshot summaries carry the provenance of the Python writer.

A Windows file lock serializes workspace mutations. SQLite records attempt status, retries, write intent, physical observations, row identities and snapshot IDs. Before writing, the executor loads each current Iceberg table and checks snapshot ancestry, the expected write-unit binding, referenced object locations and complete physical row equality. It can reconcile a committed table even when the ledger contains only an intent. A partially committed sequence may have advanced one or two tables. A committed suffix beyond that incomplete sequence, unknown ancestry or changed physical rows causes refusal. Metadata conflicts and uncertain outcomes are held for reconciliation. The approach assumes that the workspace lock governs every writer to the namespace.

Post-recovery verification checks the recovery writer's physical provenance and invokes the approved M4 history verifier against three exact repaired snapshots. It compares the full prefix with the separate PostgreSQL audit export and the closed Kafka capture. The report includes physical multiplicity, historical identity and amounts, per-invoice revision counts and the independently checked final projection. Publication requires a verified report and a fresh check of its exact snapshots. The original verified point remains available for reads if repair is incomplete or unverifiable.

## Safe redrive of an expired Flink transaction

The drill uses the retained Debezium CDC fixture for source sequence 2 and XID 749. It publishes the transaction to a fresh native Kafka broker and withholds line 2, source line-topic partition 0 offset 3. The first Flink worker's 5-second assembly deadline creates a genuine `incomplete` dead letter. The harness captures the actual rejected input and DLQ coordinates and verifies the buffered slots against the expired state. A separate Flink job on the isolated broker receives the retained records plus the missing original CDC line. It revalidates transaction membership, ordering and amounts and emits the exact stable revision already present in the retained M5 capture. Independent M2 evidence matches the revision identity, invoice and amounts.

The resolution binds the original dead-letter record, withheld event, revalidated output and independent evidence by digest. The fault and resolution artifacts preserve both brokers' relevant Kafka coordinates, with original CDC offsets recorded in the retained fixture. Redelivering all six CDC records produces one logical output. A subsequent line with its net raised by one fils under the same transaction identity produces a genuine `late_or_reused_xid` dead letter. Certification of that later boundary is held. The earlier resolution applies to the single closed, verified repair and specific expired record. The M5 conflict captures preserve their original contents and still block their affected cuts.

## Read-only publication and rollback

An operator first records a verified report for the starting read target and explicitly approves it. After recovery, a separate `approve` action checks the latest report, current proof and source/run and then activates one versioned manifest. The manifest contains the report and evidence references, warehouse, committed cut, and all three table UUIDs and snapshot IDs. Manifest insertion, activation history and the single active pointer commit together in SQLite with full synchronization. A reader obtains the whole set in one statement. The `read-active` command opens the referenced Iceberg snapshots and returns the checked invoice view. A stale or unverified report fails before any pointer update. Rollback rechecks the previous approved manifest and atomically restores it. Business release remains held throughout this simulation.

## Reproduce on Windows

Use the approved native runtimes and builds from the M4 and M5 runbooks. Set the M5 root and recovery UUID to the retained `partial` run, or run the M5 `demo --scenario all` first. Use a fresh direct directory under `runs/` for M6 and run commands serially because the SeaweedFS ports are fixed. [M4 runbook](M4_COMPLETION.md#reproduce-on-windows) [M5 runbook](M5_COMPLETION.md#reproduce-on-windows)

```powershell
$m5Root = 'runs/m5-full-03'
$m5Run = (Get-Content "$m5Root/recovery-run.json" -Raw | ConvertFrom-Json).recovery_run_id
$m6Root = 'runs/m6-repeat'
$m6Args = @('--m5-root', $m5Root, '--m5-run-id', $m5Run, '--workspace', $m6Root)
$aegisPython = '.venv/Scripts/python.exe'

# Reassess the exact M5 cut and write the dry-run plan.
$plan = & $aegisPython -m lab.m6_recovery @m6Args plan --scenario partial --dry-run | ConvertFrom-Json
if ($plan.status -ne 'EXECUTABLE') { throw 'Plan refused' }
$plan.replay_interval
$anchor = & $aegisPython -m lab.m6_recovery @m6Args anchor --plan-id $plan.plan_id | ConvertFrom-Json
$prior = & $aegisPython -m lab.m6_recovery @m6Args approve --report-id $anchor.report_id --operator 'recovery operator' | ConvertFrom-Json

# Inject the native partial write, then retry the plan in a new process.
$interrupted = & $aegisPython -m lab.m6_recovery @m6Args execute --plan-id $plan.plan_id --interrupt-after-header 3 | ConvertFrom-Json
if ($interrupted.verdict -ne 'UNVERIFIABLE') { throw 'Expected the interrupted run to be held' }
$first = & $aegisPython -m lab.m6_recovery @m6Args execute --plan-id $plan.plan_id | ConvertFrom-Json
$second = & $aegisPython -m lab.m6_recovery @m6Args execute --plan-id $plan.plan_id | ConvertFrom-Json
if ($first.verdict -ne 'VERIFIED' -or $second.verdict -ne 'VERIFIED' -or $second.table_commits -ne 0) {
    throw 'Replay or idempotency check failed'
}
$firstHistory = $first.logical_history | ConvertTo-Json -Depth 10 -Compress
$secondHistory = $second.logical_history | ConvertTo-Json -Depth 10 -Compress
if ($firstHistory -ne $secondHistory) { throw 'Replayed history changed' }

# Verify explicitly and activate the latest verified report.
$verified = & $aegisPython -m lab.m6_recovery @m6Args verify --plan-id $plan.plan_id | ConvertFrom-Json
$active = & $aegisPython -m lab.m6_recovery @m6Args approve --report-id $verified.report_id --operator 'recovery operator' | ConvertFrom-Json
& $aegisPython -m lab.m6_recovery @m6Args read-active
$rollback = & $aegisPython -m lab.m6_recovery @m6Args rollback --operator 'recovery operator' | ConvertFrom-Json
if ($active.verified_cut -ne 4 -or $rollback.manifest_id -ne $prior.manifest_id) { throw 'Publication or rollback failed' }
& $aegisPython -m lab.m6_recovery @m6Args active

# Run the real isolated Kafka and Flink quarantine and redrive drill.
$redrive = & $aegisPython -u -m lab.m6_redrive @m6Args | ConvertFrom-Json
$env:AEGIS_M5_INTEGRATION_ROOT = (Resolve-Path $m5Root).Path
$env:AEGIS_M6_REDRIVE_ROOT = $redrive.artifacts
& $aegisPython -m unittest discover -s tests -v
```

Each `execute` performs independent verification and stores a full assessment. `verify` reopens the current target and produces a new assessment. These commands use exit status 2 for a held repair or rejected input. The SQLite ledger, plan files, assessment JSON and redrive artifacts remain under the ignored run directory. Kafka and Flink native runs may need the normal Windows user environment when Java's directory writability check fails in the managed sandbox. Source services and the primary warehouse remain offline during recovery.

## Native observations

The primary M6 run is `runs/m6-native-01` using the approved M5 source at `runs/m5-full-03`. The dry run selected cut 2 and identified Kafka revision offsets 1 and 2 for sequences 3 and 4. The sequence 3 header advanced before its ledger observation. The interrupted result held certification. Restart reconciled four existing writes including that header and committed five remaining writes. Repeat execution reconciled all nine writes and made zero commits. Verified history contained four headers, nine lines and four tax rows. Invoice 202 had two historical revisions and its final gross was 189 fils. Invoices 101 and 303 had one revision each. The final gross values were 6,363 and 19,089 fils respectively.

| Repaired table | Verified cut 4 snapshot | Rows |
| --- | ---: | ---: |
| Headers | `2460007062028290814` | 4 |
| Lines | `1811975858282083510` | 9 |
| Tax | `3359591854599033299` | 4 |

The CLI explicitly approved cut 2, approved and read the repaired cut 4 manifest, then restored the identical cut 2 manifest. `runs/m6-native-01/publication.json` records both approved manifests, the checked read and the rollback result. The repaired publication used report `1fe585467cb226992bed9bc189d31f59d84853c9c15866eca5ae96782f65d137`.

The resumed execution took 12.64 seconds including 1.00 second for post-repair verification. The M6 SeaweedFS working-set sample was 146.3 MiB. Its data directory measured 378,185 bytes and the replay ledger measured 98,304 bytes. The isolated redrive took 54.29 seconds in the normal Windows user environment, including broker startup and checkpoint completion. Working-set samples were 211.5 MiB for Kafka, 218.4 MiB for the quarantine Flink job and 229.9 MiB for the redrive Flink job. Kafka data used 30,745 bytes and retained checkpoints used 70,518 bytes. These are fixture sizes and spot measurements.

## Regression evidence

Before changes, all 40 approved tests passed in 135.380 seconds with the retained M5 native results enabled. The standalone Iceberg probe reported zero incorrect choices across 216 availability combinations. Its SHA-256 remains `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`.

All 50 tests passed in 294.386 seconds with both integration roots enabled. The added checks exercised native Iceberg interruption and retry across service restarts, exact physical and logical idempotency, verified read publication and rollback, corrupted history refusal, and the retained real Flink quarantine and redrive artifacts. The deterministic and native refusal cases recorded zero unsafe approvals. The test runner emitted one SQLite connection `ResourceWarning` at interpreter shutdown after the successful suite. The recorded output is in `runs/m6-native-01/regression.log`. `pip check` reported no broken requirements.

During finalization, Windows reused a stopped Flink PID for Microsoft Edge. The isolation check now tests the tracked PIDs for the Java executable used by the approved Flink workers. All 11 M5 checks passed again after the correction. The final native redrive rerun verified both actual Kafka input deliveries and finished in 44.39 seconds. It emitted one logical revision and held the conflicting boundary. The focused rerun passed nine checks. The native Iceberg test used the full-suite run. `runs/m6-native-01/redrive-final.json` identifies the final redrive artifacts.

## Milestone closure

The closure run passed all 50 tests in 254.892 seconds with zero failures and zero skips. It used `runs/m5-full-03` for the M5 integration cases and `runs/m6-native-01/redrive-25d034c5e260494280a2dc7a94a39a84` for the final native Flink redrive. The native Iceberg replay, interruption, corruption refusal and manifest rollback test also passed. The full output is in `runs/m6-native-01/final-regression.log`.

The closure run reproduced the SQLite connection warning. Running the two M0 probe tests alone reproduced it again. Their test fixture retained the PyIceberg catalog created by the probe, so class cleanup now disposes its SQLAlchemy engine before removing the temporary warehouse. Both affected tests then passed in 7.490 seconds with `ResourceWarning` reporting and allocation tracing enabled, with no warning emitted. The cleanup changes only the regression fixture. The original probe still matches its M0 commit byte for byte and independently passed all 216 availability combinations. The diagnostic and confirmation logs are `sqlite-warning-diagnostic.log`, `sqlite-warning-fixed.log` and `final-probe.log` under `runs/m6-native-01`.

The M0 through M5 tag objects and commit targets were preserved. Git's ignore checks covered runtime binaries, credential files, local databases, generated data and recovery artifacts. The tracked-file and reachable-history audits found none of those artifacts.

## Design limits and ten-times workload

Separate Iceberg appends preserve stream provenance and leave all approved service configurations and data formats in place. Each role has its own commit, so operator approval requires a fresh full-prefix verification. A multi-table commit service would change the approved storage architecture. Using the audit outbox as write input would couple reconstruction and verification. The drill uses its independently exported content exclusively as evidence. The redrive is a scoped processing demonstration on genuine retained CDC records, with the exact verified envelope available at its closed Kafka boundary.

At ten times the workload, the executor's full-table checks after each commit and scans of growing snapshot ancestry dominate runtime. The fixture creates one small Parquet append per table and sequence after the starting copy. Bounded Arrow batches and keyed reconciliation against retained commit observations would reduce repeated scan work. Checkpoint capacity and Kafka retention would need to cover the validated recovery range and the wait for approvals. The three stores and ledger share one laptop and filesystem failure domain. Expiry or mutation of a referenced snapshot invalidates its proof. The supported writer model is one local process at a time, reconciling at-least-once inputs by stable identity against version 1 tables.
