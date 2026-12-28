# Project AEGIS | M3 local streaming verification

M3 is implemented locally and ready for master review. On 28 December 2026, one initial revision and three streamed revisions matched independently exported evidence through cut 4. A separate fault drill recovered an incomplete transaction from a persisted checkpoint after terminating the Flink JVM.

## Verification summary

| Check | Result |
| --- | --- |
| Approved M0–M2 regression suite | All 29 passed before implementation in 172.539 seconds and after implementation in 155.459 seconds. |
| Standalone probe | All 216 combinations exercised, 210 with invoice mismatches, zero incorrect choices. SHA-256 `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`. |
| Pinned Python dependencies and offline Java build | `pip check` and the cached Maven build passed. |
| M3A real-service regression | Passed under `runs/m3a-regression-b2` after the readiness fix. Snapshot, live commit, rollback exclusion, publication permissions, worker resume, durable records and consumer offset across broker restart, and offline evidence through cut 4 passed. |
| M3 real-service verification | Passed under `runs/m3-b4`, including the controlled fault and state restoration tests below. |

## Continuous pipeline and independent evidence

The final run is under `runs/m3-b4`. See `m3-results.json` for the measured results, full revision envelopes, transactions and test outcomes. PostgreSQL source `4d4d9e67-e96e-4028-bdd0-0f8de40b11c5` used business run `6900cd40-d1a4-47bd-bcf2-e55068bcf243`. The live Kafka namespace was `aegis_4d4d9e67-e96e-4028-bdd0-0f8de40b11c5`.

PostgreSQL, Kafka, Connect with Debezium and Flink ran together for all three live writes. Flink first consumed the pre-existing invoice's four snapshot rows. The test then committed sequences 2–4, checking the writer's PostgreSQL XID against Debezium and the emitted revision after each commit. Each line list below preserves the invoice's line order. Amounts are in fils.

| Sequence | Coverage | Invoice | Line nets | Tax | Gross | XID | BEGIN to END WAL positions |
| ---: | --- | ---: | --- | ---: | ---: | ---: | --- |
| 1 | Snapshot baseline | 101 | 2020, 4040 | 303 | 6363 | — | — |
| 2 | Live | 202 | 4040, 8080 | 606 | 12726 | 749 | 27530424–27588600 |
| 3 | Live | 303 | 6060, 12120 | 909 | 19089 | 756 | 27737720–27739112 |
| 4 | Live revision | 202 | 40, 60, 80 | 9 | 189 | 757 | 27739264–27740824 |

For XID 757 the real consumer saw both boundaries first, then header, tax and all three lines. It emitted after the seventh distinct record. The live dead-letter topic was empty. Kafka retained four baseline records and three revision envelopes across an orderly broker restart. Both versions of invoice 202 were available for comparison.

The M2 auditor exported the outbox with its own account. After PostgreSQL and Connect stopped, the verifier read the Kafka outputs again and validated the evidence manifests, checksums and committed prefix offline. Source, run, sequence, revision UUID, invoice ID, gross, ordered nets and tax agreed for every covered sequence. AED is required by the source schema. The M2 images supply business identity. They omit WAL positions and XID, which the live test checked separately. Request IDs and audit recording times belong to the evidence path.

Controlled changes to copies of the consumed records produced `missing_live:2` for an omission, `contents:2` for a changed gross or revision ID, and `conflicting_duplicate:2` for a conflicting repeat. An identical repeated envelope counted as one duplicate. These changes were confined to the comparison inputs.

## Interruption and fault verification

This stage used Kafka and Flink after the database and Connect stopped. The verifier derived synthetic cases from the actual sequence 2 records. It sent them on the isolated `.drill.input` topic in a chosen order and kept all resulting records in the `.drill` namespace. The controlled sequences below are independent of the committed run.

1. JVM 1884 received END, line 2, header, BEGIN and tax at offsets 0–4 for XID 9001. The output topic was empty. The operator logged five buffered records followed by completion of checkpoint 2. The verifier confirmed its metadata on disk, then forcibly terminated the JVM hosting both Flink managers.
2. JVM 5572 started from `checkpoints/drill/75ae6b454f26316bd4c0985e09f58e23/chk-2/_metadata`. The operator reported restored state. Its first input was offset 5, the missing first line, with five events already in keyed state. This establishes recovery of the source position and partial transaction. The resulting sequence 11 envelope contained the two original net amounts. Replaying all six inputs produced six duplicate detections and no second envelope.
3. The job accepted a delayed line at offset 62 behind the watermark while its transaction was open. It published sequence 20 once. An extra copy of the header raised the exact duplicate total to seven. The complete drill produced two validated envelopes and 16 dead-letter records.

| Controlled fault | Observed response |
| --- | --- |
| Reused completed XID with a different revision | Six events quarantined as `late_or_reused_xid` |
| Conflicting line at the same order | `conflicting_slot` |
| Second XID claimed a published run and sequence | `business_conflict` |
| Wrong collection count or repeated line ordinal | `invalid_counts` and `invalid_line_order` |
| Incorrect gross | `invalid_amounts` |
| BEGIN positioned after the first rows or foreign source name | `ambiguous_membership` and `wrong_source` |
| Missing BEGIN and missing line in two transactions | Two `incomplete` records containing buffered state. A boundary sent after expiry produced one further `late_or_reused_xid` record. |

The interruption case used a 180-second deadline to allow a JVM restart. New transactions in the restored drill used six seconds. The retained logs are `flink-before-interruption.log`, `flink-restored.log` and `flink-continuous.log`. The live job completed checkpoint 4 before clean cancellation.

## Guarantees and resource measurements

Flink takes filesystem checkpoints every two seconds with up to three retained per job. The Kafka sink uses **at-least-once delivery** and requests acknowledgments from all in-sync replicas. A failure after a Kafka write and before the associated checkpoint completes can replay an output. Downstream consumers must compare the stable business key and payload. This test killed a process during incomplete input and explicitly restored the job. Automated failover, distributed machine loss, long outages, and a crash between sink write and checkpoint completion remain untested.

The JVM used a 320 MiB heap cap, 128 MiB direct-memory cap, serial GC and two active processors. The sample was taken after the fourth source commit with all services running. Working sets may count shared pages more than once. CPU seconds are cumulative by process. These are spot measurements.

| Windows process group | Working set MiB | Private memory MiB | CPU seconds |
| --- | ---: | ---: | ---: |
| Flink MiniCluster | 235.5 | 247.5 | 13.64 |
| Kafka broker/controller | 213.1 | 236.6 | 10.72 |
| Connect and Debezium | 468.9 | 334.7 | 26.91 |
| PostgreSQL, nine processes | 132.2 | 32.6 | 0.61 |

The retained checkpoint files totaled 127,510 bytes and Kafka data 141,441 bytes after shutdown. Flink's runtime classpath contained 48 JARs totaling 86,003,366 bytes. Windows lacks the Unix file-descriptor metric and Flink logged a duplicate `pendingCommittables` metric registration. The verification used consumed records, operator logs and persisted files.

The Windows sandbox initially failed Flink's writable-directory check. The successful integration ran as the local Windows user outside that sandbox. Connect also briefly returned HTTP 404 during startup before registering its REST routes. The M3A launcher now retries that status within its existing readiness timeout.

## Architecture

The source commits the invoice, its revision sequence and the audit outbox image atomically. The business publication carries only invoice headers, lines and taxes. The [M3A checkpoint](M3A_CHECKPOINT.md) covers PostgreSQL, Kafka, Connect, the table schemas and the four input topics. The [captured records](examples/m3a-cdc-events.json) show the distinct row and boundary WAL positions.

```mermaid
flowchart LR
  P[PostgreSQL commit] --> B[Three business tables]
  B --> C[Debezium and Kafka Connect]
  C --> K[Three row topics and transaction topic]
  K --> F[Flink keyed state]
  F --> S[Snapshot baseline topic]
  F --> O[Validated revisions topic]
  F --> Q[Dead letter topic]
  F --> D[Local checkpoints]
  P --> A[Audit outbox]
  A --> E[M2 auditor and exporter]
  E --> M[Evidence and manifests]
  M --> R[Offline comparison]
  S --> R
  O --> R
```

The Java DataStream job uses an embedded Flink MiniCluster. One local task slot and parallelism one fit this laptop. The Kafka source reads the four partitioned inputs independently. The operator keys by the configured source prefix and maintains a map of pending and terminal XIDs, deadlines and stable identities in Flink state. This keeps the source-wide business uniqueness checks in the same checkpoint as each transaction. Processing for a given source is serial. A separate multi-host cluster would require external checkpoint storage, more memory and a partitioning strategy for these checks.

| Component | Role |
| --- | --- |
| [RevisionJob](../flink/src/main/java/aegis/RevisionJob.java) | Runs a Kafka source, event-time watermarks, keyed operator and Kafka sink. |
| [Contract](../flink/src/main/java/aegis/Contract.java) | Validates identities, boundaries, row images, ordering and amounts. |
| [Assemble](../flink/src/main/java/aegis/Assemble.java) | Buffers events in Flink managed state, detects duplicates and routes incomplete or conflicting records. |
| [Launcher](../lab/m3_stream.py) | Creates Kafka topics and supervises the Flink JVM. |
| [Integration verification](../lab/m3_verify.py) | Runs the live pipeline and isolated interruption and fault tests. |
| [Offline comparison](../aegis/m3.py) | Reads the checksum-validated M2 prefix and compares it to bounded baseline and revision captures. |

## Reproduction on Windows

Use PowerShell in `D:/AEGIS` with the [pinned Python setup](../README.md), [M2 PostgreSQL binaries](M2_ARCHITECTURE.md#windows-setup-and-shutdown) and [M3A portable runtime](M3A_CHECKPOINT.md#installation). The job uses Temurin 21.0.13.1+2, Flink 2.1.3, Flink Kafka connector 5.0.0-2.1, Kafka client 4.2.0, Kafka/Connect 4.1.1, Debezium PostgreSQL 3.4.3.Final and PostgreSQL 17.12. The build pins Jackson 2.18.2 and uses Maven 3.9.11. [Flink 2.1.3 release](https://flink.apache.org/2026/06/14/apache-flink-2.1.3-release-announcement/) · [Flink Kafka connector](https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/5.0.0-2.1/)

The first build downloads dependencies. Maven Central's SHA-512 matched the Maven ZIP during setup. The SHA-256 below pins the extracted distribution's archive.

```powershell
$repoDir = (New-Item -ItemType Directory -Force .venv/flink).FullName
$archive = 'https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.11/apache-maven-3.9.11-bin.zip'
curl.exe --fail --location $archive -o "$repoDir/maven.zip"
if ($LASTEXITCODE) { throw 'Maven download failed' }
if ((Get-FileHash "$repoDir/maven.zip").Hash -ne '0D7125E8C91097B36EDB990EA5934E6C68B4440EEF4EA96510A0F6815E7EEADB') {
    throw 'Maven ZIP checksum mismatch'
}
tar.exe -xf "$repoDir/maven.zip" -C $repoDir
if ($LASTEXITCODE) { throw 'Maven extraction failed' }
$env:JAVA_HOME=(Resolve-Path .venv/cdc-tools/jdk-21.0.13.1+2).Path
$env:MAVEN_OPTS="-Xmx256m -XX:ActiveProcessorCount=2"
& .venv/flink/apache-maven-3.9.11/bin/mvn.cmd "-Dmaven.repo.local=$repoDir/repo" -B -ntp -f flink/pom.xml compile org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies "-DoutputDirectory=$repoDir/runtime"
if ($LASTEXITCODE) { throw 'Flink build failed' }
```

For offline rebuilds use the same Maven command with `-o`. Keep the generated classes and runtime JARs under `.venv/flink`. Each integration command needs a fresh output path under `runs`. The M3 verification initializes the original M3A services itself. Run the two drills sequentially.

```powershell
$env:TEMP = (New-Item -ItemType Directory -Force .venv/tmp).FullName
$env:TMP = $env:TEMP
& .venv/Scripts/python.exe lab/iceberg_restore_probe.py
& .venv/Scripts/python.exe -m unittest discover -s tests -v
& .venv/Scripts/python.exe -m lab.m3a_verify --root runs/m3a-repeat
& .venv/Scripts/python.exe -u -m lab.m3_verify --root runs/m3-repeat
```

For interactive use, initialize and serve a fresh lab following the [M3A instructions](M3A_CHECKPOINT.md#reproduce-or-operate-the-lab). In a second PowerShell terminal run the command below. Press Enter in the Flink terminal to cancel the job, then Enter in the service terminal to stop the other processes.

```powershell
& .venv/Scripts/python.exe -m lab.m3_stream --root runs/m3a-manual
```

The initial launch reads earliest retained offsets. To recover, serve the same lab and add `--restore` with the full path of the retained completed checkpoint's `_metadata` under `checkpoints/live/<job-id>/chk-<number>`. Use the corresponding job ID and completed checkpoint number from the job log. Preserve the whole checkpoint directory. Starting fresh can replay previously emitted data.

## Event contract and safeguards

* **Identity.** Each configured topic starts with `aegis_<source UUID>`. The job validates the row source, schema, table, Kafka key, run and committed sequence. It checks each row's `transaction.id` against `source.txId` and `source.lsn`. Each boundary's key matches its own `XID:LSN` value. The XID is scoped to the source. Ordered row WAL positions must increase within the inclusive BEGIN and exclusive END positions. Commit timestamps must agree. An overlapping second candidate for the same XID cannot replace a buffered slot. The lab retains terminal history and quarantines differing reuse, even a potentially valid later incarnation. PostgreSQL wraparound requires an explicit source epoch and reconciliation strategy for long-running deployment.
* **Completeness.** One BEGIN, one END and exactly the distinct indicated row positions are required. END must declare one header, one tax and the remaining positive line count. The job checks total order and the M2 writer's header, consecutive lines and tax order, per-table ordinals, row keys, common run and sequence, revision UUID, positive invoice ID, AED and timestamp. Nonnegative integer fils must satisfy `net = 20 × tax` and `gross = net + tax` with checked 64-bit arithmetic.
* **Stable outputs.** The JSON key field `id` is also the UTF-8 Kafka key. The `.revisions` key is `source UUID/run UUID/seq`. Its value includes the complete business image, revision ID, ordered net amounts, XID, WAL bounds and event count. The job also reserves the revision UUID within the run. Processing timestamps and Kafka coordinates are excluded from logical duplicate checks.
* **Bootstrap.** Snapshot reads have null transaction metadata. The `.baseline` topic retains each such row with input position, key and value. Its identity adds table and line number where applicable. The verifier supplies an explicit baseline cut, then compares snapshot rows and live envelopes independently against every corresponding committed revision.
* **Unresolved data.** The `.dlq` topic carries a reason and the rejected record or the pending state at expiry. Conflicts before completion close that XID. Conflicts after emission require review of the prior output. There is no automatic retraction. Processing-time timers report missing evidence even when input stops. The normal deadline is 60 seconds from first arrival. Event timestamps drive two-second bounded-out-of-orderness watermarks and a late-input counter. The operator can accept late rows while the transaction is still open.
* **Storage.** Each output has one partition, replication factor one, seven-day or 64 MiB retention and 8 MiB segments. The Flink operator's per-source history grows for the lifetime of the bounded lab. Production would need retention rules tied to replay and XID lifetimes. Local disk loss can destroy all three paths.
