# Benchmark results

These measurements belong to the M7 implementation at `2759a01` and the synthetic scope below. They predate audit remediation. The retained 1,860 samples and the unsuccessful native repair remain historical evidence.

The deterministic comparison covers 10 searches and 14 declared candidates at each of 1,000 and 10,000 synthetic invoices. The approved independent-evidence verifier had zero false accepts and selected the newest provable point in every applicable case. Aggregate checks accepted all six known invalid candidates. Internal consistency checks accepted four, including an internally balanced swap and an omitted complete invoice.

| Outcome per scale | A · Aggregate | B · Internal | C · Independent |
| --- | ---: | ---: | ---: |
| Declared candidates | 14 | 14 | 14 |
| Known valid / invalid / unknown | 7 / 6 / 1 | 7 / 6 / 1 | 7 / 6 / 1 |
| False accepts / known invalid | 6/6 (100%) | 4/6 (66.7%) | 0/6 (0%) |
| False rejects / known valid | 0/7 (0%) | 0/7 (0%) | 0/7 (0%) |
| Unverifiable candidates | 1 | 1 | 3 |
| Candidates unvisited after selection or interruption | 3 | 2 | 1 |
| Incomplete searches | 0 | 0 | 1 |
| Selections without mandatory proof | 3 | 2 | 0 |
| Wrong selections or wrong absence of a selection | 8 | 6 | 0 |
| Selected cuts below an expected provable cut | 0 | 0 | 0 |

The candidate denominators are all declared candidates with known data truth. A false reject is an explicit invalid verdict for known-valid data. Proof refusal and interrupted search remain separate outcomes. The seven known-valid candidates include two whose independent evidence is missing or damaged. “Wrong selection” includes selecting when the oracle expects refusal, failing to select an expected cut, or selecting a different cut. Search and selection counts are out of ten scenarios. A/B selections are benchmark outcomes with no publication path. The omission result assumes the configured relative row counts. An independently attested expected row count could expose that omission.

## Run and method

```powershell
$run = "runs/m7-$([guid]::NewGuid().ToString('N'))"
& .venv/Scripts/python.exe -m lab.m7_benchmark --config benchmarks/config.json --output "$run/results.json"
if ($LASTEXITCODE) { throw 'Measurement failed. Keep the failure record.' }
& .venv/Scripts/python.exe -m lab.m7_publish_benchmarks "$run/results.json" "$run/published"
```

Both commands require fresh destinations. A failed or interrupted scale records completed scales and the failure in a separate `*.failed-*.json` file. The publisher stages both files together and refuses failed runs. Keep all runs and use another directory for a repeat.

Use the fixed seed 123 and the same pinned candidate sets across policies. Each run builds four variants of two versions in real local Iceberg tables, with independent in-memory evidence created before mutation. The oracle is a separate scenario specification consulted after execution. It sends neither its data truth nor its expected selection to any policy. The mixed set uses exact version pins 2/1/2 with cut 1 available. The missing-snapshot scenario supplies an unusable pin and a valid older cut. The interrupted search allows exactly one candidate evaluation. C uses the approved M1 planner and exact snapshot reader; evidence integrity and identity comparison run in full. A checks relative row counts and both portfolio equations. B adds unique keys, related-invoice membership, prescribed line slots and exact integer arithmetic. Native history has variable line counts. The supplemental native comparison checks revision membership using the actual history keys.

Run one warm-up and 30 measured repetitions per scenario, policy and scale. Raw repetition `-1` is the first attempt of that combination after fixture creation. Policy order rotates by repetition. Each repetition constructs a new reader with the scan cache disabled. OS cache is uncontrolled and warehouse construction creates and reads metadata before timing. Neither first attempts nor subsequent repetitions are labelled cold-cache. Setup, reporting and cleanup are outside the timed verification interval. Use Python wall-clock and process CPU timers. p95 is nearest rank, the 29th of the 30 measured samples. Snapshot read time includes catalog metadata and Arrow decoding. Evidence comparison isolates the exact identity/amount comparison call. Other search time includes evidence validation, record inspection and SQLite reconciliation. Phase timers overlap the enclosing search and verification timers.

## Latency and storage

| Clean input | A median / p95 | B median / p95 | C median / p95 |
| --- | ---: | ---: | ---: |
| 1,000 invoices | 21.5 / 25.4 ms | 42.2 / 59.6 ms | 63.8 / 76.5 ms |
| 10,000 invoices | 21.8 / 42.8 ms | 219.4 / 559.8 ms | 480.7 / 1,110.9 ms |

```mermaid
xychart-beta
  title "Median verification time at 10,000 invoices"
  x-axis ["Aggregate", "Internal", "Independent"]
  y-axis "Milliseconds" 0 --> 500
  bar [22, 219, 481]
```

| C clean input | Search median / p95 | Snapshot reads median / p95 | Exact evidence comparison median / p95 | Process CPU median / p95 |
| --- | ---: | ---: | ---: | ---: |
| 1,000 invoices | 63.8 / 76.5 ms | 21.0 / 24.7 ms | 2.4 / 4.2 ms | 62.5 / 78.1 ms |
| 10,000 invoices | 480.6 / 1,110.8 ms | 23.1 / 49.2 ms | 30.9 / 74.5 ms | 500.0 / 1,031.3 ms |

C's invalid-to-verified fallback took 115.3 ms median and 167.9 ms p95 at 1,000, and 1,128.8 ms median and 3,187.0 ms p95 at 10,000. The timings include the host's normal Windows scheduling and filesystem conditions. Background archive extraction and the tail of the existing regression run overlapped part of the benchmark scheduling. Treat the distribution as local observations.

Measured on the project Windows 11 laptop (Intel Core i5-8300H, four cores/eight threads, 8 GB installed RAM), Python 3.13.7, NumPy 2.3.5, PyArrow 25.0.0 and PyIceberg 0.12.0. The Windows process-lifetime peak working set was 118.6 MiB after 1,000 and 152.0 MiB by the end of 10,000, including fixture creation. This is one process and does not represent per-policy or per-repetition peaks. File lengths totalled 482,886 and 2,260,450 bytes respectively, in 132 files including 24 Parquet objects at each scale. Those lengths describe all stored fixture variants and metadata. Physical I/O bytes were not measured. No measured configuration timed out or failed. The deliberate budget interruption is an expected outcome.

The 100,000-invoice scale is unmeasured. The 10,000-invoice clean C median was 7.5 times the 1,000-invoice median while median snapshot read time rose from 21.0 to 23.1 ms. The observed cost is in validation and reconciliation outside the snapshot read. The larger run would materialize multiple complete Arrow fixtures and validation maps per candidate while the host had about 0.81 GiB of physical memory available during the measurement window. The 30-repetition expanded run was left unmeasured to protect the host's memory margin.

- [Detailed summaries by scale, policy and scenario](../benchmarks/results/summary.json)
- [Raw individual samples, including warm-ups](../benchmarks/results/samples.csv)
- [Versioned configuration](../benchmarks/config.json)

## Native scope and objectives

The supplemental native comparison reopens the M5 SeaweedFS recovery warehouse with the primary offline. It compares the same two exact candidates in seven existing fixtures. C runs the approved M5 assessment and exact restored-history verifier. A compares counts and totals across the complete history, and B adds a gap-free sequence and transaction membership check from the observed rows.

| Native effect | Aggregate | Internal | Independent |
| --- | ---: | ---: | ---: |
| False accepts / 4 known invalid | 2 | 1 | 0 |
| False rejects / 10 known valid | 0 | 0 | 0 |
| Unverifiable / 14 declared | 0 | 0 | 4 |
| Unvisited / 14 declared | 6 | 5 | 2 |
| Incomplete / 7 searches | 1 | 1 | 1 |
| Unsafe with missing proof / 7 | 2 | 2 | 0 |
| Wrong selections / 7 | 4 | 3 | 0 |
| Stale selections / 7 | 0 | 0 | 0 |

The aggregate baseline accepted a missing superseded revision, and the internal baseline caught the gap. Both selected the wrong-invoice cut and both selected a cut in cases where independent evidence was missing or damaged. C selected cut 2 when the newest candidate was invalid and refused or held the search in the appropriate cases. [Exact native decisions](../benchmarks/results/native-cases.json)

The experimental RTO was fixed at 120 seconds to the first smoke-tested, independently verified read target. The retained M6 demonstration had a short replay phase, and the 120-second target gives this laptop time to start recovery storage, verify the starting point, execute the scripted approval and open the approved manifest. The experimental RPO was fixed at zero missing committed transactions after controlled replay. The prepared synthetic fixture has a proven final audit head and retained Kafka payloads through that head. The drill also measures time to the fully repaired approved read.

The clock starts immediately before reopening the prepared native recovery services and building a fresh M6 workspace for the simulated disruption. Staging the original PostgreSQL/Kafka/Flink stream and restore copies occurs before the timed incident. The timed drill revalidates the starting proof, then uses the actual M6 planner, writer, repaired history checks and approval gate. The smoke test reopens the approved read and checks the manifest cut, historical row counts and invoice coverage. Scripted approval durations include revalidation and ledger activation. Human response time is unknown. The M2 audit includes an application/source occurrence timestamp. It does not supply an independently recorded PostgreSQL commit instant paired with the simulated disruption, so the time-based data gap is unknown.

| Native attempt | First verified read | Fully repaired verified read | Initial → final gap | Repair outcome |
| --- | ---: | ---: | --- | --- |
| Initial monitored attempt | 28.50 s | — | 2 → unknown | Cut 4 upload refused |
| Standalone | 31.90 s | 67.34 s | 2 → 0 | Cut 4 verified and read |
| Monitor validation | 32.53 s | 73.13 s | 2 → 0 | Cut 4 verified and read |

Each successful run made nine table commits to copy the prior prefix and replay the two missing sequences. Approval went from cut 2 to cut 4 and rollback restored cut 2. The repaired SeaweedFS process peaked at 92.4 MiB standalone and 102.2 MiB alongside monitoring. The respective data directories contained 444,588 and 444,064 bytes by file length. Both successful runs used separate service sessions for planning, the starting read and repair. The earlier monitored attempt remained unverified after SeaweedFS denied a multipart upload. The failed attempt is included in the observed run count. The two successful samples do not support a tail-latency claim.

- [Standalone native measurement](../benchmarks/results/native-recovery.json)
- [Monitored native measurement](../benchmarks/results/native-recovery-monitored.json)
- [Refused native attempt](../benchmarks/results/native-recovery-refused.json)
