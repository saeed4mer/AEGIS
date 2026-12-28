# Project AEGIS | M3A checkpoint

M3A adds a local change data capture (CDC) pipeline for the three business invoice tables. Debezium reads committed changes from PostgreSQL's write-ahead log (WAL) and produces row and transaction metadata to Kafka. The M2 exporter reads `audit.outbox` through its read-only auditor account and publishes its own evidence files.

The PostgreSQL replication slot lets the database retain WAL records that Debezium may still need. Connect's saved source offset tells the worker where to resume reading PostgreSQL. A Kafka consumer group's offset tells that group where to resume reading a Kafka partition.

```mermaid
flowchart LR
    W[Invoice writer] --> P[PostgreSQL transaction]
    P --> B[Three invoice tables]
    P --> A[Audit outbox]
    B --> D[Business publication and logical slot]
    D --> C[Debezium in Kafka Connect]
    C --> K[Kafka row and transaction topics]
    A --> E[M2 auditor and exporter]
    E --> M[Independent evidence files and manifests]
```

## Runtime and deployment

| Component | Version or configuration |
| --- | --- |
| Host | Windows 11 build 26300, Intel Core i5-8300H with four cores and eight logical processors, 7.89 GiB visible RAM |
| Storage | At assessment, C: had 38.9 GiB available and D: had 925.3 GiB available to the process. The lab uses D: for packages, logs and data. |
| Java | Eclipse Temurin x64 JDK 21.0.13.1+2, portable |
| Kafka and Kafka Connect | Apache Kafka 4.1.1, Scala 2.13 distribution. One KRaft broker/controller and one distributed-mode Connect worker with one task. |
| Debezium | PostgreSQL connector 3.4.3.Final, bundled PostgreSQL JDBC 42.7.7 and PostgreSQL's built-in `pgoutput` |
| PostgreSQL | EDB portable Windows x64 17.12, provisioned as a dedicated AEGIS database |
| Python | Existing 64-bit 3.13.7 environment plus optional `confluent-kafka==2.13.2` for the lab and verification |

Docker was installed but its Linux engine pipe was missing. WSL reported no installed distributions. The system Java was 8. Portable native binaries use the existing PostgreSQL setup and avoid installing services or a Linux guest. The Debezium release was built and tested by its maintainers against Kafka 4.1.1. [Debezium 3.4 releases](https://debezium.io/releases/3.4/release-notes) · [Apache Kafka downloads](https://kafka.apache.org/downloads/)

## Installation

Run the commands in PowerShell from `D:/AEGIS` after completing the [Python setup](../README.md#run-on-windows) and the [portable PostgreSQL setup](M2_ARCHITECTURE.md#windows-setup-and-shutdown). Package downloads require network access. The extracted files can be reused offline. Copy the pinned archives to `.venv/cdc-tools` to install from a local cache.

```powershell
$aegisCdcToolDir = (New-Item -ItemType Directory -Force .venv/cdc-tools).FullName
Push-Location $aegisCdcToolDir
try {
    $aegisCdcPackages = @(
        @{
            File = 'jdk.zip'
            Url = 'https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip'
            SHA256 = 'bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2'
        },
        @{
            File = 'kafka.tgz'
            Url = 'https://archive.apache.org/dist/kafka/4.1.1/kafka_2.13-4.1.1.tgz'
            SHA256 = '791e8ee6996982d8055829367a80391f94c1bca7329b2fbb658bfc211a77472e'
        },
        @{
            File = 'debezium.tar.gz'
            Destination = 'plugins'
            Url = 'https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/3.4.3.Final/debezium-connector-postgres-3.4.3.Final-plugin.tar.gz'
            SHA256 = '7a4f5899fd31977ff1f1b7166619ed81c3df243cc3fbc29ebc7a89b5f0d61ebd'
        }
    )
    foreach ($aegisCdcPackage in $aegisCdcPackages) {
        if (-not (Test-Path -LiteralPath $aegisCdcPackage.File)) {
            curl.exe --fail --location --retry 2 $aegisCdcPackage.Url --output $aegisCdcPackage.File
            if ($LASTEXITCODE) { throw "Download failed for $($aegisCdcPackage.File)" }
        }
        if ((Get-FileHash -LiteralPath $aegisCdcPackage.File -Algorithm SHA256).Hash -ne $aegisCdcPackage.SHA256) {
            throw "Checksum mismatch for $($aegisCdcPackage.File)"
        }
        $aegisCdcDestination = '.'
        if ($aegisCdcPackage.Destination) {
            $aegisCdcDestination = (New-Item -ItemType Directory -Force $aegisCdcPackage.Destination).FullName
        }
        tar.exe -xf $aegisCdcPackage.File -C $aegisCdcDestination
        if ($LASTEXITCODE) { throw "Extraction failed for $($aegisCdcPackage.File)" }
    }
} finally {
    Pop-Location
}
& ./.venv/Scripts/python.exe -m pip install -r requirements-m3a.txt
& ./.venv/Scripts/python.exe -m pip check
```

The JDK archive matched the publisher's SHA-256. The Kafka archive matched the publisher's SHA-512, `eb2433e5330e4915a777fcc47447780e81a5041aacf0f787e5b5d06d767da7d484afb9f2ca8651e61769f2256f36967f6481baf17429b289bc2b1e6962640deb`. The Debezium archive matched Maven Central's SHA-1, `3f97c42f0f200008457e6980cc01aec55298a39a`. The SHA-256 values above were recorded from those verified bytes. The downloaded Windows x64 CPython 3.13 Kafka client wheel had SHA-256 `931233798306b859f4870ec58e3951a2bd32d14ef29f944f56892851b0aafab0`. [Temurin archive checksum](https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip.sha256.txt) · [Kafka archive checksum](https://archive.apache.org/dist/kafka/4.1.1/kafka_2.13-4.1.1.tgz.sha512) · [Debezium archive checksum](https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/3.4.3.Final/debezium-connector-postgres-3.4.3.Final-plugin.tar.gz.sha1)

Keep the Debezium JARs together under `plugins/debezium-connector-postgres`. The worker scans the parent `plugins` directory so it loads the connector and dependency JARs as one plugin.

## Reproduce or operate the lab

```powershell
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& ./.venv/Scripts/python.exe -m unittest discover -s tests -v
& ./.venv/Scripts/python.exe -m lab.m3a_verify --root runs/m3a-reproduction
```

Choose a fresh path under the ignored `runs/` directory for each verification. The command initializes its own cluster, reserves loopback ports, publishes synthetic data, checks the services and shuts them down. `verification.json` records offsets, evidence coverage and resource measurements, and `cdc-events.json` holds the Kafka records read by the verifier. See `broker.console.log`, `connect.console.log` and `postgres/postgres.log` in that run directory for service diagnostics. `--tools` and `--pg-bin` override the portable runtime paths.

To keep a lab running while inspecting it from a second PowerShell session, initialize the directory once and serve it in the foreground. Press Enter in the serving terminal to stop Connect, Kafka and PostgreSQL in that order. Run `serve` again with the same directory to retain Kafka data, the Connect configuration and offsets, and the PostgreSQL slot. The first serve of a manually initialized lab snapshots its current tables, which are empty unless preseeded. Use the verification command for the demonstrated preseeded snapshot.

```powershell
& ./.venv/Scripts/python.exe -m lab.aegis_cdc init --root runs/m3a-manual
& ./.venv/Scripts/python.exe -m lab.aegis_cdc serve --root runs/m3a-manual
# In the second terminal while serve is running
$aegisCdcRun = Get-Content -Raw runs/m3a-manual/m3a-lab.json | ConvertFrom-Json
Invoke-RestMethod "http://127.0.0.1:$($aegisCdcRun.connect_port)/connectors/aegis-postgres/status"
Invoke-RestMethod "http://127.0.0.1:$($aegisCdcRun.connect_port)/connectors/aegis-postgres/offsets"
```

## Source and topic configuration

The PostgreSQL cluster keeps M2's 12 connection slots and 32 MiB shared buffers. M3A configures logical WAL, one replication slot, two WAL senders and a 256 MiB per-slot WAL retention limit enforced at checkpoints. The administrator creates publication and slot `aegis_business_cdc`. The connector uses that publication and keeps the slot on shutdown. The publication and connector table filters both specify `business.invoice_header`, `business.invoice_line` and `business.invoice_tax`. [PostgreSQL 17 replication configuration](https://www.postgresql.org/docs/17/runtime-config-replication.html) · [Debezium PostgreSQL configuration](https://debezium.io/documentation/reference/3.4/connectors/postgresql.html)

The CDC login has `REPLICATION`, database connect, business schema usage and read grants on the three published tables. The verifier checks that it cannot read the outbox or run counter, and cannot update invoice rows. The replication attribute is privileged on a shared PostgreSQL server, so run this connector only against the dedicated lab cluster. The password lives in the local credential file and enters Connect through an allowlisted environment provider. The persisted connector configuration carries the provider reference. The Kafka and Connect endpoints use loopback plaintext and assume a trusted local user and private runtime directory.

The topic prefix is `aegis_<PostgreSQL source UUID>`, which binds a stream to a single source installation. It is present in every business record's `source.name`. The four CDC topics have one partition each and use delete retention of seven days or 64 MiB per partition, with 8 MiB segments. Kafka enforces retention by segment. Topic auto-creation is disabled. Distributed Connect uses the compacted `aegis-connect-configs`, `aegis-connect-offsets` and `aegis-connect-status` topics. The worker flush interval is one second. Kafka uses `__consumer_offsets` for consumer-group positions. A separate `aegis-smoke` topic exercises produce, consume and committed consumer-group resume. All topics use replication factor one. Each JVM is capped at 256 MiB heap with serial GC and two active processors. [Kafka Connect user guide](https://kafka.apache.org/41/kafka-connect/user-guide/)

## CDC event contract

JSON keys and values are unwrapped. The consumer adds Kafka `topic`, `partition` and `offset` to each saved record. Debezium `source.lsn` is a WAL position, Kafka offset is a position within one topic partition, and `after.seq` is the committed per-run business sequence from M2.

| Topic suffix | Key | Value |
| --- | --- | --- |
| `.business.invoice_header` | `run_id, seq` | Row envelope with `after` fields `run_id, seq, invoice_id, revision_id, gross, occurred_at, currency` |
| `.business.invoice_line` | `run_id, seq, line` | Row envelope with `after` fields `run_id, seq, line, net` |
| `.business.invoice_tax` | `run_id, seq` | Row envelope with `after` fields `run_id, seq, tax` |
| `.transaction` | `id` | `status, id, ts_ms, event_count, data_collections` |

The row envelope includes `before, after, source, op, ts_ms, ts_us, ts_ns, transaction`. The invoice writer inserts each revision, producing `op=c` with null `before`. Streamed rows carry `source.txId` and `source.lsn` and the transaction fields `id, total_order, data_collection_order`. Read the key and `after` fields for the business identity. The header timestamp is a UTC string, and monetary fields use integer fils.

The tested PostgreSQL connector emitted `transaction.id` as `<XID>:<row LSN>` on each streamed row. Each boundary used its own WAL position in the same token format. The row and boundary XIDs agreed, while the full tokens changed across the transaction. The first row and `BEGIN` shared a position in the sample, and `END` carried the commit position. Preserve the source UUID and the WAL positions when correlating XIDs across streams. PostgreSQL can reuse XIDs after wraparound. `BEGIN` has null counts. `END` carries the total emitted row count and per-collection counts, with collection IDs such as `business.invoice_line`. The boundary key mirrors its own value's `id`.

The controlled initial snapshot emitted `op=r` rows with null `transaction`. The four observed `source.snapshot` markers were `first`, `first_in_data_collection`, `last_in_data_collection` and `last`. Snapshot `source.txId` and `source.lsn` describe the snapshot's position. Treat snapshot rows separately from live transaction-boundary processing. Ordering is local to a Kafka partition. The four CDC topics have separate partitions, so consumers must allow the boundary and table records to arrive in any cross-topic order. [Debezium transaction and snapshot events](https://debezium.io/documentation/reference/3.4/connectors/postgresql.html)

## Verified local run

The 2026-12-28 run under `runs/m3a-verify-04` used source UUID `117b858e-3c47-4af9-ad70-5ad2335a0cf9` and business run UUID `8715c273-89ba-414d-8fcb-546d9432e4e3`. The 16 samples cover the initial snapshot, the live invoice and the invoice delivered after the worker restarted. Each sample contains synthetic data, Kafka coordinates and JSON keys and values as consumed. The full set of 22 CDC records and the verification report are in the ignored run directory. [Captured CDC samples](examples/m3a-cdc-events.json)

| Actual Kafka topic | Partition | Observed offsets |
| --- | --- | --- |
| `aegis_117b858e-3c47-4af9-ad70-5ad2335a0cf9.business.invoice_header` | 0 | 0–3 |
| `aegis_117b858e-3c47-4af9-ad70-5ad2335a0cf9.business.invoice_line` | 0 | 0–7 |
| `aegis_117b858e-3c47-4af9-ad70-5ad2335a0cf9.business.invoice_tax` | 0 | 0–3 |
| `aegis_117b858e-3c47-4af9-ad70-5ad2335a0cf9.transaction` | 0 | 0–5 |

The other five topics were `aegis-connect-configs`, `aegis-connect-offsets`, `aegis-connect-status`, `aegis-smoke` and `__consumer_offsets`, each with one partition. The publication and broker inventory excluded the audit outbox.

| Check | Observed result |
| --- | --- |
| Initial snapshot | Sequence 1 produced four read records and zero transaction boundaries. |
| Live invoice | Sequence 2, XID 749, produced one header, two lines and one tax row. Total order was 1–4. `BEGIN` was `749:27530424` and `END` was `749:27531792`, with total count 4 and collection counts 1, 2 and 1. |
| Rollback | Invoice 999 staged at sequence 3 in XID 750 and rolled back. The next committed invoice reused sequence 3 in XID 751, establishing that CDC had passed the aborted transaction. The observed output carried no rows or boundaries from XID 750. |
| Connect restart | Connect's persisted `lsn_commit` was 27534848 before shutdown. Sequence 4 committed in XID 752 while the slot was inactive. Kafka showed no new CDC records during that downtime. The worker retrieved its stored offset and delivered four rows plus two boundaries. The persisted `lsn_commit` advanced to 27536368 and the slot's sampled `confirmed_flush_lsn` advanced from `0/1A41A10` to `0/1A42BF0`. The four CDC topics had exactly the expected 22 records after the restart. |
| Broker restart | All 22 CDC records reread identically by topic, partition and offset. The smoke producer wrote at offsets 0 and 1 across the restart. The same consumer group resumed at offset 1 after its first commit and committed offset 2. |
| Independent evidence | The auditor-only exporter published manifests for sequences 1–3 and 4. With PostgreSQL stopped, the evidence reader validated the manifests and read invoice IDs 101, 202, 303 and 404 through cut 4. |

## Resource measurements

The host initially had 637 MiB of available RAM. The table is a single Windows process sample after the restarted Connect worker delivered sequence 4. CPU is cumulative for the sampled process lifetime. PostgreSQL covers the postmaster and eight processes reported by PostgreSQL at the time. Summed working sets can count shared pages more than once.

| Service | Working set (MiB) | Private memory (MiB) | CPU seconds |
| --- | ---: | ---: | ---: |
| Kafka broker/controller | 213.8 | 238.5 | 9.44 |
| Kafka Connect with Debezium | 477.2 | 343.0 | 23.75 |
| PostgreSQL processes | 131.1 | 32.4 | 0.53 |

After shutdown, PostgreSQL used 50,265,456 bytes, Kafka data 44,431 bytes, Kafka and Connect file and console logs 1,224,785 bytes, and audit evidence 2,040 bytes. Extracted Java, Kafka and the Debezium plugin used about 466 MiB combined. Cached archives and the Kafka client wheel used about 332 MiB. The disk figures measure file contents on D: and exclude the existing Python and PostgreSQL installations.

## Regression checks

All 29 approved tests passed before implementation in 159.280 seconds and after implementation in 103.423 seconds. The standalone Iceberg probe reported zero incorrect choices over all 216 availability combinations. Its SHA-256 was `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`. The M3A verification command completed successfully with real services. A separate fresh run verified the documented `init` and `serve` commands and foreground shutdown. `pip check` reported no broken requirements.

## Delivery and operational limits

Connect and Kafka persist state on one machine. Kafka with replication factor one and the M2 evidence store share the laptop's failure domain. A prolonged connector outage can invalidate the WAL slot at a checkpoint if retained WAL passes the configured limit. Check slot health before resuming. On an invalidated slot, preserve the original run and plan a fresh initialization and explicit reconciliation. Kafka retention can also expire historical records.

The verification exercises an orderly worker stop and restart with new PostgreSQL writes during its downtime, plus an orderly broker restart. A disconnect near an offset commit can redeliver messages. The lab leaves Kafka Connect source exactly-once mode at its default disabled setting. Delivery under abrupt termination, power loss, load and long downtime remains unmeasured.

M3A stops here at the model-switch checkpoint. M3B awaits the project owner's authorization. The existing lab, its captured records and the source-scoped XID and WAL positions above are the inputs for the next phase.
