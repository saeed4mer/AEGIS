# AEGIS — Evidence-Based Data Recovery Verification and Controlled Replay

[![AEGIS quality gates](https://github.com/saeed4mer/AEGIS/actions/workflows/quality.yml/badge.svg?branch=main)](https://github.com/saeed4mer/AEGIS/actions/workflows/quality.yml)

AEGIS verifies restored financial transaction data against independently retained PostgreSQL evidence, selects the newest provable recovery point in a declared set of Iceberg snapshots, and reconstructs missing history in isolation. An operator can then activate or roll back a versioned read-only manifest. Business write release remains held.

**What the lab showed**

| Experiment | Observed result |
| --- | --- |
| Iceberg restore combinations | All 216 synthetic combinations passed aggregate checks, while 210 contained invoice-level inconsistencies. In the V6/V5/V6 restore, 999 of 1,000 invoices mismatched. |
| Verification policies | Independent evidence accepted none of the six known-invalid benchmark candidates at either tested scale, 1,000 or 10,000 invoices. Aggregate checks accepted all six. |
| Interrupted replay | Retry reconciled four already committed writes and completed five remaining commits. Repetition made **zero additional commits**. |

[Browser lab](#browser-lab) · [Run on Windows](#run-on-windows) · [Three-minute demo](docs/demo.md) · [Benchmarks](docs/benchmarks.md) · [Native runbook](docs/runbook.md)

## Browser lab

Start at `/` for the scroll story, then use `/explore` to compare a two-invoice restore and walk through a recorded AEGIS recovery. At `/lab`, generate invoices or upload a compatible CSV, preview and validate the rows, and seal the PostgreSQL source evidence. Run a native experiment on that dataset, inspect the invoice and snapshot findings, and download the report as text or JSON.

The live lab offers an older tax snapshot and a missing-evidence scenario. Successful replay creates a separately verifiable repaired target. Read-only approval is an explicit CLI operation and business writes remain held.

![Browser recovery report showing rejected cut 3, selected cut 2, verified repair at cut 3, and the restored tax amount for invoice 4103](assets/browser-recovery.png)

[Browser setup and CSV format](web/README.md) · [Release checks](docs/RELEASE_CHECKLIST.md)

## Why a balanced restore can be wrong

Suppose the source records AED 60 for invoice A and AED 40 for invoice B. A restore assigns AED 40 to A and AED 60 to B. Both datasets contain two invoices totaling AED 100. This small example illustrates the failure mode. In the actual Iceberg experiment, a mixed-version restore kept the gross total at **AED 1,050,525.00** while assigning incorrect values to 999 invoices.

1. **Aggregate reconciliation** compares counts and totals. It loses the link between each amount and its invoice, so discrepancies can cancel out.
2. **Internal consistency** joins headers, lines and taxes and checks their arithmetic and membership. Coordinated changes can keep all three tables consistent, and a complete invoice omitted from all three leaves no orphan to detect.
3. **Independent source evidence** supplies the expected committed invoices and versions. Comparing exact snapshot rows with that evidence exposes coordinated changes and omissions. Missing or incomplete proof can prevent certification.

## System architecture

The warehouse boundaries below are logical. The primary, restored and repaired warehouses, the evidence and the ledger share one Windows laptop and disk. [Architecture and trust boundaries](docs/architecture.md)

### Source, streaming and retained inputs

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 12, "rankSpacing": 24, "curve": "linear", "wrappingWidth": 145}}}%%
flowchart TD
    PG["PostgreSQL<br/>Invoice + audit outbox"]
    CDC["Debezium<br/>Kafka CDC topics"]
    Flink["Flink transaction assembly"]
    Events["Kafka validated revisions"]
    Writer["Flink Iceberg history writer"]
    Primary["Primary Iceberg warehouse"]
    Restored["Isolated restored warehouse"]
    Audit["Separate auditor export"]
    Evidence["Sealed source evidence"]
    DLQ["Dead letters and quarantine"]
    Capture["Retained Kafka capture"]

    PG -->|Business rows| CDC --> Flink --> Events --> Writer --> Primary
    Primary -->|Pinned copies| Restored
    PG -->|Outbox| Audit --> Evidence
    Flink -->|Incomplete input| DLQ
    Writer -->|Rejected input| DLQ
    Events --> Capture
    DLQ --> Capture

    classDef source fill:#e4effc,stroke:#2563a6,color:#152637;
    classDef stream fill:#e7edf4,stroke:#516984,color:#152637;
    classDef evidence fill:#dff5ec,stroke:#13775b,color:#12382c;
    class PG,CDC source;
    class Flink,Events,Writer,Primary,Restored,DLQ,Capture stream;
    class Audit,Evidence evidence;
```

### Verification, replay and read publication

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 12, "rankSpacing": 24, "curve": "linear", "wrappingWidth": 145}}}%%
flowchart TD
    Restored["Restored warehouse"]
    Evidence["Sealed source evidence"]
    Capture["Retained Kafka capture"]
    Verify["Candidate verifier"]
    Plan["Recovery planner"]
    Replay["Isolated recovery writer<br/>SQLite commit reconciliation"]
    Repaired["Repaired warehouse"]
    Recheck["Independent post-repair check"]
    Operator["Approve or roll back"]
    Pointer["SQLite read pointer"]
    Manifest["Versioned read-only manifest"]
    Observe["Read-only exporter<br/>Prometheus → Grafana"]

    Restored --> Verify
    Evidence --> Verify
    Capture -->|Coverage| Verify
    Verify --> Plan --> Replay --> Repaired --> Recheck --> Operator --> Pointer --> Manifest
    Capture -->|Replay payloads| Replay
    Evidence --> Recheck
    Verify -.-> Observe
    Pointer -.-> Observe

    classDef stream fill:#e7edf4,stroke:#516984,color:#152637;
    classDef evidence fill:#dff5ec,stroke:#13775b,color:#12382c;
    classDef recovery fill:#f0e8fc,stroke:#7049a6,color:#2f2045;
    classDef monitoring fill:#fff0d9,stroke:#9b601b,color:#422b13;
    class Restored,Capture stream;
    class Evidence evidence;
    class Verify,Plan,Replay,Repaired,Recheck,Operator,Pointer,Manifest recovery;
    class Observe monitoring;
```

### From source commit to checked read

1. PostgreSQL commits an invoice revision and its audit image in one transaction. A separate auditor exports a contiguous source-evidence prefix.
2. Debezium captures committed changes. Kafka retains the table events and transaction boundaries. Flink assembles and validates revisions, and its history writer appends them to three Iceberg tables with separate snapshot histories.
3. After an inconsistent restore, AEGIS evaluates declared candidates newest first. Each candidate binds the three exact snapshots to a committed sequence. The verifier compares the full history through that sequence with independent evidence and checks the retained stream coverage.
4. The planner identifies a provable gap. The writer reconstructs the prefix and replays the missing revisions into the isolated repaired warehouse. Independent verification checks the resulting history before explicit approval can activate its read-only manifest. Rollback reactivates the previous verified read target.

### Engineering decisions

| Choice | Reason |
| --- | --- |
| PostgreSQL and transactional outbox | Commit business data, its sequence and its audit image together so a rolled-back revision cannot appear in the evidence prefix. |
| Kafka with retained offsets | Bound the inputs used in proof and replay, inspect redeliveries and resume consumption from recorded positions. |
| Flink managed state and checkpoints | Assemble changes that arrive across topics and restore partially buffered transactions after interruption. |
| Iceberg snapshots | Identify the exact history available in each table after separate commits and recover superseded revisions. |
| Independent source export | Preserve a comparison point outside the change stream and recovery writer, including identities that disappear downstream. |
| SQLite ledger | Reconcile uncertain table commits on retry and atomically switch the read-manifest pointer. |
| Snapshot-bound approval | Revalidate the exact candidate or repaired target before approval and rollback, including its table and snapshot identities. |
| Prometheus and Grafana | Expose the difference between verified history and the active read target, along with refusal and freshness signals. |

[Architecture decision records](docs/architecture-decisions.md)

## Benchmark results

The correctness comparison uses the six known-invalid deterministic candidate instances at each tested scale.

| Verification policy | Invalid candidates accepted |
| --- | ---: |
| Aggregate checks | 6/6 |
| Internal consistency | 4/6 |
| Independent evidence | 0/6 |

| Clean dataset | Aggregate median | Internal median | Independent median |
| --- | ---: | ---: | ---: |
| 1,000 invoices | 21.5 ms | 42.2 ms | 63.8 ms |
| 10,000 invoices | 21.8 ms | 219.4 ms | 480.7 ms |

Independent verification builds and validates per-invoice records, then compares exact identities and amounts against source evidence. At 10,000 invoices, validation and reconciliation accounted for much of the additional time. The local Windows laptop run retained 1,800 measured executions and 60 warm-ups. OS cache conditions were uncontrolled and the 100,000-invoice scale was unmeasured. This is the historical M7 latency distribution, measured before audit remediation. The results describe the constructed candidates and workloads.

[Methodology and results](docs/benchmarks.md) · [Raw samples](benchmarks/results/samples.csv) · [Summary](benchmarks/results/summary.json)

## Recovery demonstration

Cut 4 has incomplete historical tax records in the restored warehouse. The verifier selects cut 2, and retained Kafka inputs support replay of sequences 3 and 4. The controlled interruption leaves an Iceberg commit ahead of its reconciliation ledger entry. Retry reconciles four existing writes and makes five remaining commits. A repeat makes zero new commits. An independent check verifies repaired cut 4, the operator approves its read manifest, and rollback restores the cut 2 read manifest.

[Three-minute walkthrough](docs/demo.md) · [Native recovery evidence](docs/M6_COMPLETION.md) · [Independent re-audit](docs/FINAL_REAUDIT.md#7-native-integration-and-permission-validation)

## Observability

The provisioned Grafana dashboard shows the source evidence frontier, latest independently verified cut, active approved cut, per-table progress, and the gap from the source frontier to the verified cut. It shows verification refusals and held business release, and distinguishes missing observations from stale artifacts. The offline exporter has no live Flink pending-transaction count. Monitoring reads recorded state and has no approval authority.

![Grafana recovery operations after rollback, showing source and verified cut 4, active read cut 2, and HELD business release](assets/grafana-operations.png)

After rollback, the source and verified cuts are **4** and the active approved read cut is **2**. The verified recovery gap is zero and business release is **HELD**. The dashboard was captured from a fresh scrape of retained lab state.

[Monitoring setup and capture guide](docs/runbook.md#monitoring) · [Retained Grafana query evidence](benchmarks/results/monitor-validation.json)

## Run on Windows

Use PowerShell at the repository root with 64-bit Python **3.13.7**. The original probe builds temporary local Iceberg tables and needs no external services after dependency installation.

```powershell
python --version
python -m venv .venv
$aegisPython = '.venv/Scripts/python.exe'
& $aegisPython -m pip install -r requirements.txt
& $aegisPython -m pip check
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& $aegisPython lab/iceberg_restore_probe.py
& $aegisPython -m aegis mixed
```

For the portable regression suite, also install requirements-m3a.txt and make native PostgreSQL 17.12 available as described in the [regression runbook](docs/runbook.md#portable-regression). With the two native fixture environment variables unset, the suite skips five fixture-based methods.

```powershell
& $aegisPython -m unittest discover -s tests -v
```

The [full Windows runbook](docs/runbook.md) covers PostgreSQL, Kafka, Debezium, Flink, SeaweedFS, recovery, and monitoring.

### Run the M2 offline recovery drill

Configure AEGIS_PG_BIN using the [PostgreSQL setup](docs/M2_ARCHITECTURE.md#windows-setup-and-shutdown) and use a fresh output directory. The drill exports evidence, stops the source and assesses six scenarios. [M2 results](docs/M2_COMPLETION.md)

```powershell
$m2Output = "runs/m2-$([guid]::NewGuid().ToString('N'))"
& $aegisPython -m lab.m2_demo --pg-bin $env:AEGIS_PG_BIN --output $m2Output
& $aegisPython -m aegis.m2.recovery --recovery "$m2Output/clean" --evidence "$m2Output/evidence" --cut 3
```

## Repository navigation

| Area | Start here |
| --- | --- |
| Original Iceberg experiment | [Probe](lab/iceberg_restore_probe.py), [M0 results](docs/M0_COMPLETION.md) |
| Independent verification and audit export | [Exact snapshot verifier](aegis/planner.py), [PostgreSQL source](aegis/m2/source.py), [outbox exporter](aegis/m2/exporter.py) |
| Streaming and history writer | [Flink assembly](flink/src/main/java/aegis/Assemble.java), [Iceberg writer](lakehouse/stream/src/main/java/aegis/history/HistoryJob.java) |
| Restored-history assessment | [History verifier](aegis/history.py), [recovery candidate evaluator](aegis/recovery.py) |
| Controlled replay and publication | [Planner](aegis/replay_plan.py), [writer](aegis/replay.py), [ledger](aegis/replay_ledger.py), [operator CLI](lab/m6_recovery.py) |
| Browser and live intake | [Frontend](web/), [loopback intake](lab/ui3_intake.py), [native browser experiment adapter](lab/ui4_recovery.py) |
| Test and measurement evidence | [Tests](tests/), [benchmarks](benchmarks/), [dashboard provisioning](monitoring/) |
| Operations and project records | [Runbook](docs/runbook.md), [validation](docs/validation/), [development history](docs/history/) |

## Verification and engineering quality

The independent re-audit assessed implementation commit [5d25ff4](https://github.com/saeed4mer/AEGIS/commit/5d25ff430ae9b541d20d9a1f3d5b9792fb228b34) as **PASS WITH LIMITATIONS** and closed all eight original findings. It confirmed that mismatched candidate proof and conflicting repeat inputs are rejected. The full local suite passed all **67 tests** with zero skips, and a separate native permissions test passed. The hosted Windows workflow passed the original probe, portable regression and artifact checks with five explicit native fixture skips. Historical benchmark and audit records are retained.

[Original audit](docs/FINAL_TECHNICAL_AUDIT.md) · [Remediation](docs/AUDIT_REMEDIATION.md) · [Independent re-audit](docs/FINAL_REAUDIT.md) · [Hosted CI run](https://github.com/saeed4mer/AEGIS/actions/runs/52539074055/job/162551851603)

## Limitations

- The lab shares a physical laptop and disk. It assumes a trusted PostgreSQL writer, protected independent evidence and a controlled local recovery writer.
- Transport is at least once. Recovery is limited to declared candidates with usable evidence and pinned snapshot objects. Replay depends on retained, bounded inputs.
- Publication is read-only and business writes remain held. Historical benchmark observations used prepared synthetic fixtures. The browser lab supports the documented bounded CSV contract and two controlled scenarios. Time-based RPO is unknown and 100,000 invoices were unmeasured.
- The experiments establish neither a production disaster recovery guarantee nor regulatory certification.
