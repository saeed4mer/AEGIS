# Project AEGIS | M4A checkpoint

M4A gives AEGIS a local place to keep historical invoices. The Iceberg REST catalog registers tables and points clients at table metadata. The metadata identifies each committed version and lists the Parquet objects used by that version. Parquet stores the actual rows in columns. Java and Python use the same service endpoints and can ask for a version by its snapshot ID.

## Runtime and deployment decision

The lab uses the native Windows AMD64 SeaweedFS 4.59 binary. A single `weed mini` process runs the master, volume server, filer, S3 gateway and Iceberg REST catalog. The filer metadata and volume objects persist together under the run directory on `D:`. Docker Desktop was installed, but its Linux engine pipe was unavailable. Project Nessie 0.110.2 was tested with its official standalone JAR on Temurin 21. The JAR aborted on Windows during cache invalidation startup because its DNS resolver requires `/etc/resolv.conf`, even with no peer servers configured. SeaweedFS provides both required APIs in one supported native process. [Nessie standalone distribution](https://projectnessie.org/nessie-0-110-2/) · [SeaweedFS Iceberg REST Catalog](https://github.com/seaweedfs/seaweedfs/wiki/SeaweedFS-Iceberg-Catalog)

| Component | Version | Compatibility evidence |
| --- | --- | --- |
| Windows | Windows 11 26H2, build 26300, AMD64 | Native launch on the project laptop |
| SeaweedFS | 4.59, Windows AMD64 | S3 and Iceberg REST on separate loopback ports in `weed mini` |
| Java | Eclipse Temurin 21.0.13.1+2 | Same portable JDK as M3 |
| Java Iceberg | 1.12.0, Hadoop client 3.4.2 | Standalone REST catalog, Parquet and S3 client via `lakehouse/pom.xml` |
| Python | 3.13.7, PyIceberg 0.12.0, PyArrow 25.0.0 | Existing pinned environment and snapshot reader |
| Flink | 2.1.3, Java 21 | Iceberg 1.12.0 publishes a Flink 2.1 runtime. Maven resolved `iceberg-flink-runtime-2.1:1.12.0`. Its streaming sink awaits M4B. [Iceberg 1.12.0 support matrix](https://iceberg.apache.org/blog/apache-iceberg-1.12.0-release/) |
| Maven | 3.9.11 | Existing portable build tool |

The S3 endpoint is `http://127.0.0.1:18333`, and Iceberg REST is `http://127.0.0.1:18181`. The catalog grants access with local OAuth client credentials. Iceberg clients use a separate key with S3 Read, Write and List grants on the two AEGIS buckets. The catalog key has Admin permission within this dedicated instance. The launcher generates the credentials in `credentials.json` inside the ignored run directory and supplies service-internal signing keys and a generated admin password in the service process environment. Both endpoints use HTTP on loopback. The administrative scope and shared machine make this a single-user lab deployment. `s3://aegis-history` is reserved for business history and `s3://aegis-m4a-probe` holds integration fixtures. Server telemetry, the Admin dashboard, WebDAV, the message broker and the Lance endpoint are disabled. SeaweedFS Mini retains its internal loopback control listeners.

The laptop has an Intel Core i5-8300H, eight logical processors and 8 GiB installed RAM. Windows reported 7.89 GiB usable and 1.16 GiB free in the environment sample. The 256 GB NVMe SSD backed `C:` with 38.8 GiB free. The 1 TB SATA HDD backed `D:` with 922.7 GiB free. The active native server binary and Java dependency copy total about 322 MiB, plus about 52 MiB if retaining the download ZIP. Maven's dependency cache also keeps source copies. The lab sets SeaweedFS to eight 128 MiB volumes with a Go soft memory target of 128 MiB and two logical processors. The short-lived Java client uses a 192 MiB heap cap. The Go target is a tuning input. Windows measures a process working set separately, including resident mapped pages.

## Observed checkpoint run

The completed run is `runs/m4a-checkpoint/`. In each table, Python appended `(revision=1, amount_fils=100)` and Java appended `(revision=2, amount_fils=250)`. Both clients read only the first row at the older snapshot and both rows at the newer snapshot. The Java client used Iceberg `useSnapshot`. Python used the existing AEGIS `IcebergReader` with a pinned snapshot ID. The drill reopened each referenced object as Parquet through the S3 API and checked its byte size and one-row footer against the Iceberg file entry.

| Table in `m4a_probe_9185a6fae649` | Python snapshot | Java snapshot | Distinct Parquet objects |
| --- | ---: | ---: | --- |
| `revisions` | `8666292191459828684` | `7133310142258753335` | `00000-0-ad49587a-5af1-4870-b0c5-350f1ab3082b.parquet` (1,001 bytes), `java-2c3d0fb4-361d-46d9-b7d5-a7e4c2aaea95.parquet` (718 bytes) |
| `amount_check` | `8891643708463783878` | `7889149885118064558` | `00000-0-cd57d607-1c01-4016-8d98-139815d73ce8.parquet` (1,001 bytes), `java-3cbca0ea-a188-4a33-b21a-6ea72a389d7e.parquet` (718 bytes) |

SeaweedFS PID `17252` stopped with exit code `0` and released its listeners. The next process, PID `21624`, reopened the same table UUIDs, metadata locations, parent links, snapshot IDs and Parquet paths. Both clients repeated all four exact reads. The three empty version 1 history definitions also reopened with the same field IDs and Iceberg identifier fields. The business warehouse was empty at the end of the run. Anonymous S3 and catalog requests both returned HTTP `403`. Windows reported 11 listeners for the service, all on `127.0.0.1`, and none after either graceful shutdown. `m4a-results.json`, `seaweed.log` and `java-client.log` retain the results, including complete object and manifest paths.

| SeaweedFS measurement | First process | Restarted process |
| --- | ---: | ---: |
| Time until both endpoints passed health checks | 7.17 s | 9.14 s |
| Working set after reads | 91.0 MiB | 103.3 MiB |
| Peak working set at sample | 92.4 MiB | 104.5 MiB |
| Private memory after reads | 299.3 MiB | 291.2 MiB |
| Cumulative process CPU at sample | 10.47 s | 6.89 s |

SeaweedFS data and metadata files totaled 233,564 bytes after shutdown by file length. The earlier successful run `runs/m4a-verify-04/` recorded a 469.1 MiB peak working set after restart with the same Go tuning. These are small single-host samples. They cover a clean restart and the tested file sizes. The catalog and objects share the same disk failure domain.

The interactive smoke run started a new store with `serve`, checked both endpoints from a separate `health` invocation and shut down with Enter. Both before and after the M4A changes, the original M0 probe reproduced its 216 cases with zero incorrect choices, and all 29 Python regression tests passed, including the native PostgreSQL checks. The runs took 160.933 s and 166.609 s respectively for the regression suite. The original probe retained its SHA-256 digest `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`.

## Invoice history contract v1

The business namespace is `invoice_history` in the `s3://aegis-history` warehouse. The three Iceberg tables use format version 2, Parquet and an unpartitioned initial layout. Each table has its own schema and snapshot history. The small lab writes only a few revisions, so partitioning can be evaluated with actual file and scan measurements in M4B. The [schema definitions](../aegis/lakehouse_schema.py) specify required columns, stable Iceberg field IDs and identifier fields.

| Field ID | Common column | Iceberg type | Meaning |
| ---: | --- | --- | --- |
| 1 | `source_id` | string | Canonical PostgreSQL source UUID from M3 |
| 2 | `run_id` | string | Canonical source run UUID |
| 3 | `seq` | long | Positive, contiguous committed sequence in that source and run |
| 4 | `invoice_id` | long | Positive invoice identity across revisions in the run |
| 5 | `revision_id` | string | Canonical revision UUID, unique within the source and run |
| 6 | `input_kind` | string | `baseline` for an M3 snapshot record set or `live` for a validated revision envelope |
| 7 | `contract_version` | int | AEGIS history contract version carried by the row, initially `1` |

| Table | Additional required columns | Stable row identity within the table |
| --- | --- | --- |
| `invoice_header_history` | `8 gross_fils long`, `9 currency string`, `10 occurred_at timestamptz` | `(source_id, run_id, seq)` |
| `invoice_line_history` | `8 line int`, `9 net_fils long` | `(source_id, run_id, seq, line)` |
| `invoice_tax_history` | `8 tax_fils long` | `(source_id, run_id, seq)` |

One revision is one header, its positive consecutive line ordinals and one tax row. All three tables carry matching invoice and revision identities. The M3 contract uses AED, a timestamp from the header and nonnegative signed 64-bit integer fils. The table property `aegis.history.contract-version` starts at `1`. Iceberg metadata assigns a schema ID separately from that contract version and from the M2 evidence schema version. Identifier fields describe row identity. Iceberg does not enforce uniqueness, so duplicate and conflict checks belong in ingestion and verification.

M0–M2 stored full replacement invoice views at logical versions. In append-only history, each source revision contributes new rows. For example, if invoice 12 changes at sequences 2 and 7, the lakehouse retains both complete revision images. At cut 7, verification must find both images before selecting sequence 7 for the latest-state projection. Missing sequence 2 would fail the full history check even if the latest invoice totals still agree.

A logical recovery cut names one source and run and defines the inclusive sequence prefix through a proposed source commit. A physical snapshot ID points to one version of one table. A future candidate must pin three table identities and three snapshot IDs, track baseline coverage and unresolved conflicts, and prove the full prefix against independent M2 evidence. Each pinned table may already include later sequences. The candidate uses only rows for its source, run and prefix. Iceberg IDs are opaque and local to their tables. Commit timestamps and snapshot IDs cannot establish coverage across the three tables. Keeping old snapshots available lets the verifier open an older candidate by its original IDs. The M2 exporter and verifier keep their existing independent data path and replacement-snapshot behavior.

## Install and run on Windows

Use PowerShell in `D:/AEGIS`. Set up the [existing Python environment](../README.md#run-on-windows) and the [portable JDK and Maven](M3_COMPLETION.md#reproduction-on-windows). The first download and Maven resolve need internet access. The services, credentials, files and test traffic stay local when running the lab.

```powershell
$m4aRuntime = (New-Item -ItemType Directory -Force .venv/lakehouse).FullName
$m4aArchive = Join-Path $m4aRuntime 'seaweedfs-4.59.zip'
curl.exe --fail --location 'https://github.com/seaweedfs/seaweedfs/releases/download/4.59/windows_amd64.zip' -o $m4aArchive
if ($LASTEXITCODE) { throw 'SeaweedFS download failed' }
if ((Get-FileHash -LiteralPath $m4aArchive -Algorithm SHA256).Hash -ne '319D9BCF31F5B3BF011519C141A7670CB03DB219240353C5A5703F72F8A94481') {
    throw 'SeaweedFS ZIP checksum mismatch'
}
Expand-Archive -LiteralPath $m4aArchive -DestinationPath (Join-Path $m4aRuntime 'seaweedfs-4.59') -Force

$env:JAVA_HOME = (Resolve-Path .venv/cdc-tools/jdk-21.0.13.1+2).Path
$env:MAVEN_OPTS = '-Xmx256m -XX:ActiveProcessorCount=2'
$m4aMavenRepo = (Resolve-Path .venv/flink/repo).Path
& .venv/flink/apache-maven-3.9.11/bin/mvn.cmd "-Dmaven.repo.local=$m4aMavenRepo" -C -B -ntp -f lakehouse/pom.xml compile org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies "-DoutputDirectory=$m4aRuntime/runtime"
if ($LASTEXITCODE) { throw 'Iceberg Java client build failed' }
```

After the first build, add `-o` to the Maven command for offline rebuilds. Use a fresh run directory for each verification. The drill keeps the disposable tables and logs in that directory for review. The lab operates on one run directory at a time because its loopback ports are fixed.

```powershell
& .venv/Scripts/python.exe -u -m lab.m4a_verify verify --root runs/m4a-repeat
```

For an interactive start, run `serve` and leave that PowerShell terminal open. In a second terminal, run `health` with the same directory. Press Enter in the service terminal to shut down. Reusing that directory reopens the same catalog and storage. Keep `seaweed/` and `credentials.json` together when retaining a run.

```powershell
& .venv/Scripts/python.exe -u -m lab.m4a_verify serve --root runs/m4a-manual
```

```powershell
& .venv/Scripts/python.exe -m lab.m4a_verify health --root runs/m4a-manual
```

## Scope at handoff

This checkpoint is for master review and the model switch. M4B starts only upon explicit authorization after the switch. Release remains HELD.
