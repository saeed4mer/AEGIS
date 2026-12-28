# M2 source and durable evidence

An invoice revision replaces one invoice's full business state. A PostgreSQL transaction records the header, lines, tax and a copy of that revision in the audit outbox. An outbox is a table used to hand committed records to a separate reader. If any write fails, PostgreSQL discards the whole transaction, including the sequence increment.

```mermaid
flowchart LR
    W[Invoice writer] --> P[PostgreSQL transaction]
    P --> B[Business tables]
    P --> A[Audit outbox]
    B --> C[Read-only business copy]
    C --> I[Iceberg snapshots and inventory]
    A --> E[Read-only audit exporter]
    E --> M[Published evidence and manifests]
    I --> V[Offline M1 verifier]
    M --> V
```

## PostgreSQL model and roles

| Relation | Keys and purpose |
| --- | --- |
| `business.source` | Singleton installation UUID, minted when the dedicated cluster is initialized. |
| `business.run_counter` | One row per run UUID. `last_seq` starts at zero. |
| `business.invoice_header` | `(run_id, seq)` primary key and unique `(run_id, revision_id)`. Stores stable invoice ID, gross fils, transaction time and fixed lab currency AED. |
| `business.invoice_line` | `(run_id, seq, line)` primary key and a foreign key to the header. The write function assigns positive line numbers in payload order. |
| `business.invoice_tax` | `(run_id, seq)` primary key and foreign key to the header. One amount per revision. |
| `audit.outbox` | `(run_id, seq)` primary key, foreign key to the header and unique `(run_id, request_id)`. Stores a typed full image with IDs, gross, ordered net amounts, tax, schema version and source recording time. A unique PostgreSQL transaction ID limits each transaction to one new revision. |
| `business.run_cut` | Read-only view of the source UUID and commit sequence for a run. |

The laboratory uses one writer. Its function locks the run counter before checking for a duplicate request, updates that counter within the invoice transaction and returns the assigned sequence. The Python API returns only after commit. On an ambiguous response, use the same request ID and identical payload, including the revision ID and line order. PostgreSQL returns the original sequence on a matching retry. It raises a unique-violation error on a conflicting retry. A correction uses the same invoice ID with a new request ID and revision ID. Gross, net and tax all use signed 64-bit integer fils with nonnegative amounts, and synthetic tax is exactly one twentieth of net. The source recording time marks creation of the outbox row inside the transaction. The sequence supplies commit ordering.

The bootstrap administrator provisions the database. A non-login owner owns the tables and the write function. The writer can execute the function, and the exporter can read the run view and specified outbox columns. A separate account reads the run view and business tables for the Iceberg copy. The cluster uses randomly generated login passwords and loopback-only SCRAM authentication. The outbox has its own schema and read grants. Its full images are reserved for the evidence path.

## Evidence publication and validation

1. Acquire the process lock for the evidence directory. Read the counter and committed outbox in a single read-only `REPEATABLE READ` transaction. Confirm the source identity and every sequence through the observed head. [PostgreSQL transaction isolation](https://www.postgresql.org/docs/17/transaction-iso.html)
2. Read and validate the published prefix. Compare it with the current source history and reject drift, a sequence gap or overlapping ranges. The laboratory re-reads the full outbox to make this comparison. A repeated export at or below the current checkpoint returns that checkpoint without publishing new files.
3. Serialize the next contiguous range as canonical UTF-8 JSON Lines. Flush and sync the data and then publish it under its sequence range and SHA-256 checksum. Publish the synced manifest last. On Windows the implementation uses a same-directory write-through move with replacement disabled. The POSIX path uses a non-replacing hard link and directory sync. [Windows MoveFileExW](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexw)
4. The completed contiguous manifests are the checkpoint. Export retries reconstruct it by validating those manifests. An interruption before manifest publication can leave a `.partial-*` file or a final data file without a manifest. Neither can advance coverage. A matching orphaned final file can be reused. Orphan files for superseded ranges may be reclaimed separately once the exporter is stopped.

A manifest named `manifest-{first_seq:019d}-{last_seq:019d}.json` carries these fields.

| Field | Contents |
| --- | --- |
| `identity` | `source_id` and `run_id`, canonical UUIDs. |
| `source_kind` | `postgresql:aegis_m2:audit.outbox`. |
| `schema_version` | Integer `1` for this format and outbox record schema. |
| `first_seq`, `last_seq` | Inclusive sequence bounds. `1, 0` with zero counts declares an explicitly complete empty range. |
| `row_counts` | Committed transactions and historical header, line and tax row counts for the file. Counts include every revision in the range. |
| `exported_at` | Timezone-qualified publication timestamp. |
| `file` | The range and checksum-derived JSON Lines filename in this evidence directory. |
| `sha256` | Hash of the exact file bytes. |

The offline reader requires coverage from sequence 1 through the requested cut, or the explicit empty manifest for cut 0. It verifies the file name, hash, encoding, types, counts, schema, provenance, sequence continuity, request and revision uniqueness and the synthetic totals for every covered revision. Reading an early cut may require validating an entire file containing it. An invalid later file can leave an earlier range independently usable. Missing or invalid proof reaches the M1 planner as unavailable evidence, with the specific reason in `evidence_issues` in the M2 JSON report.

## Recovery cut and failure boundary

The business copy account projects the latest revision per invoice at the requested source sequence and reads its associated lines and tax from their own relations. The evidence reader independently reduces the exported revision history to the latest revision per invoice through that same sequence. It adapts those rows to the M1 Arrow schemas `headers(id, gross)`, `lines(id, line, net)` and `tax(id, tax)` and constructs a complete `Evidence` object. M1 still uses three full table versions per recovery candidate. The M2 adapter uses the committed cut as the M1 logical version and checks the exact snapshot IDs plus the source, run and cut stored in each snapshot's metadata. The empty range is supported by the evidence reader, while the M1 inventory uses positive logical versions.

The drill keeps the database, evidence, and SQLite/Iceberg warehouse in separate directories. The recovery command opens the SQLite catalog read-only and receives the evidence and recovery paths. It has no PostgreSQL client dependency or credential argument. The drill stops the dedicated PostgreSQL process, probes the port and waits for the preparation process to exit before launching verification in fresh processes. The M2 JSON reports the highest evidenced candidate cut and explains unavailable candidate cuts. Any later proof still missing is outside the certified prefix. Release remains `HELD`.

Keeping the two copies separate lets the drill simulate loss of the source service and detect downstream corruption. All stores in the drill share the laptop and its storage failure domain. Physical loss of the laptop can destroy the source, evidence and recovery copies together. An operator must trust the source transaction function, source identity, filesystem permissions, and inventory that pins the intended snapshots. File checksums detect inconsistent bytes. Source truth and resistance to simultaneous rewriting of evidence and manifests require additional controls. Keep the credential directory and evidence store under private local permissions. The lab tests process interruption before the manifest step and orderly database shutdown. Power-loss behavior and retention are unmeasured.

Full-prefix export, in-memory reconstruction and full Iceberg copies fit the small fixture. A larger run would need bounded reads, a retention policy and evidence storage with an appropriate failure domain. The lab's integer tax equation is a synthetic consistency rule.

## Windows setup and shutdown

Use the pinned Python environment in the [README](../README.md) and a Windows x64 PostgreSQL `bin` directory containing `initdb`, `pg_ctl` and `postgres`. The lab was verified with EDB's PostgreSQL 17.12 portable distribution. An existing installation can supply the binaries while AEGIS creates a separate data directory. The lab uses `127.0.0.1`, 12 connection slots, 32 MiB shared buffers, 2 MiB `work_mem` and 32 MiB `maintenance_work_mem`. Disk space includes the PostgreSQL files and Python packages as well as the separate runtime outputs. [PostgreSQL Windows distributions](https://www.postgresql.org/download/windows/)

One-time portable setup from the repository root uses the publisher's archive and checksum. A local copy of the archive and a Python wheel cache can also supply the dependencies. Database operation, evidence export, Iceberg reads and tests execute locally. [EDB binary archives](https://www.enterprisedb.com/download-postgresql-binaries), [archive checksum](https://get.enterprisedb.com/postgresql/postgresql-17.12-4-windows-x64-binaries.zip.sha256)

```powershell
New-Item -ItemType Directory -Force .venv/pg-tools | Out-Null
$aegisPgArchive = '.venv/pg-tools/postgresql.zip'
curl.exe --fail --location 'https://get.enterprisedb.com/postgresql/postgresql-17.12-4-windows-x64-binaries.zip' --output $aegisPgArchive
if ($LASTEXITCODE) { throw 'PostgreSQL download failed' }
if ((Get-FileHash $aegisPgArchive -Algorithm SHA256).Hash -ne 'a8cc32b7b87f849fe02f53a07a08f5f3fea1941bd607d347f1454e0502806a08') { throw 'PostgreSQL ZIP checksum mismatch' }
& ./.venv/Scripts/python.exe -m zipfile -e $aegisPgArchive .venv/pg-tools
$env:AEGIS_PG_BIN = (Resolve-Path .venv/pg-tools/pgsql/bin).Path
```

For manual inspection, initialize a fresh cluster under the ignored `runs` directory. Adjust the port if another application is using it. Subsequent commands address the same marked data directory. [PostgreSQL pg_ctl](https://www.postgresql.org/docs/17/app-pg-ctl.html)

```powershell
New-Item -ItemType Directory -Force runs | Out-Null
& ./.venv/Scripts/python.exe -m lab.aegis_postgres init --pg-bin $env:AEGIS_PG_BIN --cluster runs/manual-primary --port 55432
& ./.venv/Scripts/python.exe -m lab.aegis_postgres status --pg-bin $env:AEGIS_PG_BIN --cluster runs/manual-primary
& ./.venv/Scripts/python.exe -m lab.aegis_postgres stop --pg-bin $env:AEGIS_PG_BIN --cluster runs/manual-primary
& ./.venv/Scripts/python.exe -m lab.aegis_postgres start --pg-bin $env:AEGIS_PG_BIN --cluster runs/manual-primary
& ./.venv/Scripts/python.exe -m lab.aegis_postgres stop --pg-bin $env:AEGIS_PG_BIN --cluster runs/manual-primary
```

`Source.create_run` provisions a run and returns its source and run UUIDs. `Source.write` submits one synthetic invoice revision using `run_id`, `request_id`, `revision_id`, `invoice_id`, `gross`, `line_nets` and `tax`. For an existing run on a running cluster, set `$aegisSourceId` and `$aegisRunId` to those returned UUIDs and export with the auditor-only credential file.

```powershell
& ./.venv/Scripts/python.exe -m aegis.m2.exporter --credentials runs/manual-primary/access/auditor/credentials.json --source-id $aegisSourceId --run-id $aegisRunId --evidence runs/manual-evidence
```

The end-to-end drill and integration tests each provision and stop their own cluster on an available loopback port. The [README](../README.md) gives the commands, and the [completion report](M2_COMPLETION.md) records the actual results.
