# Project AEGIS | M4 completion report

M4 connects the validated M3 Kafka stream to a local Iceberg lakehouse and verifies historical recovery cuts against the independently exported PostgreSQL audit evidence. Release remains **HELD** for master review. The [M4A checkpoint](M4A_CHECKPOINT.md) records the approved native storage setup and the first Java and Python interoperability tests.

## Architecture and write semantics

PostgreSQL 17.12 commits the business rows and the audit outbox in one transaction. Debezium 3.4.3.Final sends business CDC to Kafka 4.1.1. The M3 Flink job emits baseline rows, validated live revision envelopes and its dead-letter records on separate topics. The M4 Flink job reads baseline and live Kafka partitions and appends header, line and tax rows to three Iceberg tables. Its quarantine topic records rejected inputs with their Kafka coordinates and the earliest known affected sequence. The evidence exporter reads the outbox through its separate database account. The Iceberg writer uses only the Kafka inputs and never reads the audit export.

The native Windows runtime uses Temurin 21.0.13.1+2, Flink 2.1.3, the Flink Kafka connector 5.0.0-2.1, Iceberg 1.12.0 with the Flink 2.1 runtime, the Hadoop 3.4.2 client libraries for Java Parquet, and SeaweedFS 4.59. The offline verifier uses Python 3.13.7, PyIceberg 0.12.0 and PyArrow 25.0.0. SeaweedFS serves Iceberg REST on `127.0.0.1:18181` and S3-compatible storage on `127.0.0.1:18333`. It stores the catalog and the warehouse on the laptop. [Iceberg 1.12.0 support matrix](https://iceberg.apache.org/blog/apache-iceberg-1.12.0-release/) · [Iceberg Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/)

| Component | Responsibility |
| --- | --- |
| [History assembly](../lakehouse/stream/src/main/java/aegis/history/HistoryAssembly.java) | Seals the baseline at a declared Kafka offset, holds out-of-order live revisions, and retains stable identities and pending rows in Flink managed state |
| [Kafka and Iceberg job](../lakehouse/stream/src/main/java/aegis/history/HistoryJob.java) | Writes append-mode Parquet through three Iceberg sinks and flushes rejected messages to Kafka with at-least-once delivery |
| [History schemas](../aegis/lakehouse_schema.py) | Defines Iceberg field IDs, row identities and integer-fils columns for all three history tables |
| [Kafka coverage](../aegis/history_coverage.py) | Checks the closed offset ranges, reconstructs baseline and live coverage, and scopes unresolved upstream and writer dead letters |
| [Offline history verifier](../aegis/history.py) | Opens pinned snapshots, verifies every revision against M2 evidence, checks physical duplicates and produces a recovery report |

The baseline fence combines a source sequence, `baseline_cut`, with an exclusive Kafka offset, `baseline_end`, for partition 0 of `.baseline`. The job waits for that fence before emitting the assembled baseline or later revisions. Live revisions above the cut wait behind missing sequences. A checkpoint retains baseline row slots, pending complete revisions, the next sequence and prior identities. The Kafka key and expected source/run identity determine whether a defect can be scoped. A conflicting reuse of a revision UUID across two sequences affects both, so the quarantine entry records the earlier sequence. Later exact redelivery of a known baseline row or live revision leaves the logical history unchanged.

Each complete revision is mapped to one header, consecutive positive line numbers and one tax row. The writer uses Iceberg's Flink `IcebergSink` with one writer per table and independent commit paths. A completed checkpoint records source/operator progress. To establish which table committed, the inventory reads that table's own snapshot ID, table UUID, schema ID, files, source-sequence coverage and summary fields, including the Iceberg Flink job, operator and committed checkpoint IDs where present. A recovered point always references three snapshots. Iceberg identifier fields describe the row key. The recovery scan detects physical duplicates by that key. The restart tests establish the measured behavior for specific failures and deliveries. End-to-end exactly-once delivery remains unproven.

## Verification contract

1. Select an explicitly inventoried cut for one source and run. Read its immutable M2 evidence prefix and the bounded Kafka capture. The capture covers the four retained partitions from offset 0 to each exclusive end. It records the writer Kafka group's checkpointed input offsets and requires a closed input boundary. Coverage is relative to that capture. A later Kafka conflict requires a new review against a new closed capture.
2. Open each table by its pinned identity and read the specified snapshot. Check metadata and Parquet paths, schema and observed sequence coverage. Restrict rows to the proposed source, run and committed sequence prefix.
3. Compare every required header, line and tax row in every revision. Check missing, unexpected, duplicate and conflicting rows and verify stable identities and exact integer amounts. A missing earlier revision fails this step even if the latest invoice state would agree.
4. Any unresolved conflict at or before the cut blocks verification. A dead letter without a reliable source-sequence association holds the full run scope. When each defect is scoped above an older cut, the verifier can search the separately pinned older candidate against the same independent evidence.
5. Construct the latest invoice state only after all history checks pass. Apply the existing AEGIS record and totals validation and return the structured recovery verdict, with release HELD. M0–M2 continue to use the existing replacement-snapshot adapter.

Independent evidence covers source and run scope, committed sequence, invoice and revision identifiers, line positions, and gross, line net and tax in integer fils. AED currency, the presence and type of `occurred_at`, input kind and history contract version are checked against AEGIS's input or schema contract. The M2 outbox's `recorded_at` has different semantics from the invoice's `occurred_at`. The lab's evolved `purchase_reference` is outside the M2 evidence contract and is excluded from the certified projection. Snapshots with unrecognized fields or incompatible monetary types are refused. The v1 streaming writer requires the approved v1 write schema. A production rollout of a v2 business input requires a writer and evidence contract decision.

## Continuous integration and regression results

In `runs/m4-continuous`, the actual M3 baseline partition supplied four records for source sequence 1. After the Iceberg baseline committed, two PostgreSQL commits ran with PostgreSQL, Connect, Kafka, M3 Flink, M4 Flink and SeaweedFS active. Each commit appeared in all three Iceberg tables. The verifier selected cut 3 after PostgreSQL and Connect stopped. `continuous-history.json` records the closed input offsets of baseline `4` and live `2` and the independent M2 comparison. Each table recorded an Iceberg commit at Flink checkpoint `6`.

| Table | Cut 3 snapshot ID | Rows | Parquet files |
| --- | ---: | ---: | ---: |
| Header history | `3499690378258146604` | 3 | 3 |
| Line history | `7378004232214165953` | 6 | 3 |
| Tax history | `1296240543179702319` | 3 | 3 |

| Windows working set sample | M3 source stage | Continuous M4 run |
| --- | ---: | ---: |
| Kafka | 221.1 MiB | 210.9 MiB |
| Debezium/Connect | 468.6 MiB | 447.3 MiB |
| PostgreSQL workers, summed | 132.5 MiB | 118.4 MiB |
| M3 Flink JVM | 237.7 MiB | 236.9 MiB |
| M4 Flink JVM | — | 420.6 MiB |
| SeaweedFS | — | 97.8 MiB |

`continuous-observed.json` records per-process samples, including the M4 JVM's 428.7 MiB peak working set at the sample and 32.77 s cumulative CPU. The continuous run retained 162,362 checkpoint bytes and 543,259 bytes of SeaweedFS data and metadata by file length. The M4 stream dependencies occupy 263,906,193 bytes in the ignored runtime classpath directory. Windows used the Java Hadoop/Parquet fallback for the tested I/O. A Hadoop server or Windows native Hadoop binaries were unnecessary for these paths.

The original probe passed before and after the changes, covering all 216 availability combinations with zero incorrect choices. All 29 approved Python regression tests passed before and after M4B, including the real PostgreSQL cases. The measured suite times were 130.703 s and 175.840 s. The probe retained its SHA-256 digest from the approved checkpoint.

## Staged restart, failure and maintenance results

The source stage retained genuine M3 Kafka records and an independent four-revision M2 export under `runs/m4b-source`. The staged drill reopened that broker with PostgreSQL and Connect stopped and used a dedicated history writer, Kafka topics, and SeaweedFS store. The files in `runs/m4-staged-final` retain the Kafka fences, exact snapshot inventories, structured reports and process logs.

| Scenario | Observed result |
| --- | --- |
| Baseline restore | The first writer stopped with three of four baseline records and live sequence 2 buffered. After restoring its checkpoint, supplying the fourth baseline record produced sequences 1 and 2. |
| Redelivery and ordering | Repeating one baseline record and one live envelope produced duplicate log entries and left all three snapshot IDs unchanged. Delivering sequence 4 before sequence 3 still emitted sequence 3 first. |
| Complete history | Cut 4 verified with four header rows, nine line rows and four tax rows. Java and Python read the exact earlier and later streaming snapshots independently. |
| Historical omission and physical duplication | Dropping sequence 2 kept the latest invoices identical because sequence 4 revised the same invoice. Recovery still refused cut 4. A separate fixture repeated the physical header at sequence 2 and was also refused. |
| Writer conflicts | A valid but different payload under sequence 3's stable identity and a fractional monetary amount at sequence 4 entered quarantine after an actual restored job. Cut 4 was blocked and cut 2 verified. |
| Upstream dead letters | An actual M3 baseline conflict scoped to sequence 1 blocked both candidates. A separate M3 dead letter without usable sequence identity held the run scope and produced `UNVERIFIABLE`. |
| Partial catalog commit | A loopback gate withheld only the tax table's REST commit. Flink completed a checkpoint and advanced its Kafka group offsets while the headers and lines committed. The tax table stayed on its older snapshot. The verifier rejected the incomplete cut 4 and selected cut 2. |
| Schema evolution | Adding the optional `purchase_reference` with Iceberg field ID 11 preserved old rows and snapshots. Sequence 4 used `PO-LAB-004` in the evolved header table. Iceberg rejected changing `gross_fils` from long to string, and the verifier refused a separate table with an unknown monetary column. |
| Compaction and retention | A Java Iceberg `RewriteFiles` commit replaced four header Parquet files with one. The complete row set and stable revision identities matched before and after. Retention tags pinned the older candidates, and both clients reopened the old and compacted snapshots. |

The clean staged cuts use the following exact IDs. The initial crash occurred after checkpoint `1` at exclusive Kafka offsets baseline `3` and live `1`. The restored job committed the first recovery cut, and the later cut 4 capture closed at baseline `5` and live `4`, including the two test redeliveries.

| Table | Staged cut 2 | Staged cut 4 |
| --- | ---: | ---: |
| Header history | `1775396658132875131` | `5674315534628165818` |
| Line history | `8336705774667013172` | `4079852371325111981` |
| Tax history | `4528099589979778989` | `5086602339855853444` |

The separate fault job completed checkpoint `3` with Kafka group offsets baseline `4` and live `3`. Headers advanced from `8045014966030817454` to `3257871086458898769` and lines advanced from `6387388928740006487` to `1864442431958466614`. The tax snapshot stayed at `7007748997346599798`, last committed at checkpoint `1`. The older physical candidate used all three checkpoint `1` snapshots and verified through source cut 2.

Maintenance reopened header snapshot `3985670561047804035` from before evolution, `1492300064370017137` before compaction, and replacement `5987769900826735406` after compaction. Four files totaling 17,364 bytes became one 4,239-byte file, with all four historical header rows preserved. In the separate partition comparison on the same four header records, an unpartitioned append planned one file for a full scan. An identity partition on invoice ID planned three files. Filtering for invoice `303` planned one file and returned one row in both layouts. The small fixture favors the initial unpartitioned write layout. The alternative bucket-transform measurement would have required an additional optional PyIceberg dependency, so the measured comparison used the supported identity transform.

In the staged lakehouse portion, working set samples were 216.0 MiB for Kafka, 429.0 MiB for the M4 Flink JVM and 91.0 MiB for SeaweedFS. Its history writer retained 363,298 checkpoint bytes. SeaweedFS data and metadata across the staged fixture namespaces totaled 1,613,496 bytes by file length after shutdown. These stage measurements are separate from the continuous measurements above.

The standalone verifier reopened the staged warehouse after SeaweedFS restarted, with the source Kafka broker stopped. It reused the saved Kafka fences, exact candidate pins and independent M2 evidence and selected cut 4 again. A capture labeled with a different writer group was refused against the same Flink snapshots. See `offline-reopen.json` and `unrelated-kafka-capture.json` in the staged run directory.

## Reproduce on Windows

Use the approved [M3 native Windows build](M3_COMPLETION.md#reproduction-on-windows) and [M4A installation](M4A_CHECKPOINT.md#install-and-run-on-windows). The M4 writer uses a separate classpath so the M3 job continues to load its existing dependencies. Start in `D:/AEGIS`.

```powershell
$env:JAVA_HOME = (Resolve-Path .venv/cdc-tools/jdk-21.0.13.1+2).Path
$env:MAVEN_OPTS = '-Xmx256m -XX:ActiveProcessorCount=2'
$m4MavenRepo = (Resolve-Path .venv/flink/repo).Path
$m4Stream = (New-Item -ItemType Directory -Force .venv/lakehouse/stream).FullName
& .venv/flink/apache-maven-3.9.11/bin/mvn.cmd "-Dmaven.repo.local=$m4MavenRepo" -C -B -ntp -f lakehouse/stream/pom.xml compile org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies "-DoutputDirectory=$m4Stream/runtime"
if ($LASTEXITCODE) { throw 'M4 streaming build failed' }
& .venv/flink/apache-maven-3.9.11/bin/mvn.cmd "-Dmaven.repo.local=$m4MavenRepo" -o -B -ntp -f lakehouse/pom.xml compile
if ($LASTEXITCODE) { throw 'M4 Java snapshot client build failed' }
```

The first dependency resolution needs Maven Central. Once the dependencies are cached, the streaming build can also use `-o`. Both drills need fresh output directories. Run them sequentially because SeaweedFS uses fixed loopback ports. The staged drill can reopen an already sealed source run by omitting `--stage-source` and naming its `--source-root`. It republishes the real M3 Kafka key and value bytes to isolated integration topics so the tests can control the order and interruption. The continuous drill consumes the original M3 topics while source commits and all services are active.

```powershell
& .venv/Scripts/python.exe -u -m lab.m4b_verify --stage-source --source-root runs/m4-source-repeat --root runs/m4-staged-repeat
& .venv/Scripts/python.exe -u -m lab.m4b_continuous --root runs/m4-continuous-repeat
```

For manual streaming, start Kafka and M3 using the [M3 runbook](M3_COMPLETION.md#reproduction-on-windows) and SeaweedFS using the [M4A runbook](M4A_CHECKPOINT.md#install-and-run-on-windows). Run `python -m lab.m4b_stream write --help` for the writer arguments. Supply the established run UUID, known baseline cut and exclusive `.baseline` offset. Reuse the same writer state directory and a retained `_metadata` file with `--restore` after interruption. Keep the entire checkpoint and retain the Kafka topics and `warehouse/` directory. For review, stop the producers and writer while keeping the broker and catalog available. Run `lab.m4b_stream capture --closed` with the explicit input-through cut, then `pin` for each candidate. `pin --snapshots` takes header, line and tax IDs in that order. Pass the capture, independent evidence directory and one or more `--candidate` files to `lab.m4b_stream verify`. It writes JSON and exits with `0` for a verified cut, `2` for an invalid history, or `3` for unavailable proof.

## Operational limits

The lab assumes one source/run per writer, one partition per Kafka channel, and a trusted local operator who retains exact offset captures and pins. Kafka retention of an initial range or loss of a snapshot invalidates the corresponding proof. A gap leaves later complete revisions pending. There is no automatic conflict resolution or replacement of committed rows, and candidate review is manual. SeaweedFS, Kafka, the checkpoints and the evidence are in the same laptop failure domain.

Unpartitioned tables fit the measured fixture. At ten times the input, the history state, retained Kafka ranges and exact cross-table scan work increase, and short checkpoint intervals can create more small Parquet files and manifest commits. A slow or interrupted table commit can also extend the time during which a newer source cut is incomplete. The lab holds the required recovery snapshots with Iceberg refs in the maintenance drill. File compaction and snapshot expiry are separate operations. The measured file counts and timings apply to the local fixture.
