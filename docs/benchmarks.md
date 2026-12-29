# Verification benchmarks

The retained Windows 11 laptop experiment measured historical M7 implementation commit **2759a01** with 1,000 and 10,000 synthetic invoices. Each scale used the same deterministic scenario definitions across policies. At each scale, the ten searches declared 14 candidates, of which seven were known valid, six known invalid, and one unknown.

| Policy | Known-invalid candidates accepted per scale | Median at 1,000 clean invoices | Median at 10,000 clean invoices |
| --- | ---: | ---: | ---: |
| Aggregate checks | 6/6 | 21.5 ms | 21.8 ms |
| Internal consistency | 4/6 | 42.2 ms | 219.4 ms |
| Independent evidence | 0/6 | 63.8 ms | 480.7 ms |

Fixtures use real local Iceberg snapshots. The scenario oracle is separate from the policies. Measured executions use a fresh reader with its scan cache disabled. Policy order rotates, fixture construction is outside the timing, and OS cache conditions were uncontrolled. Thirty measured runs and one warm-up per scenario, policy and scale yield **1,800 measured rows and 60 warm-ups**. The 100,000-invoice run remained unmeasured. The latency distribution predates audit remediation. The six invalid instances per scale are constructed cases, so these acceptance ratios apply to those cases.

Internal consistency performs identity, membership and integer arithmetic checks. Independent verification adds evidence validation and exact comparison with expected invoice identities and amounts. At 10,000 invoices the independent policy's median snapshot read was 23.1 ms versus 21.0 ms at 1,000, while median end-to-end verification increased from 63.8 to 480.7 ms. The additional cost appeared primarily in work outside the snapshot read.

- [Full methodology, percentiles, native comparison and rerun commands](M7_BENCHMARKS.md)
- [Raw samples](../benchmarks/results/samples.csv), [summary by scenario](../benchmarks/results/summary.json), [versioned configuration](../benchmarks/config.json)
- [Native comparison across seven restore scenarios](../benchmarks/results/native-cases.json)

## Prepared recovery observations

These three historical runs begin at reopening the prepared recovery service and include verification and scripted approval. Upstream stream staging, restore preparation and human response time are outside the timed interval.

| Attempt | First checked read at cut 2 | Repaired checked read at cut 4 | Outcome |
| --- | ---: | ---: | --- |
| Initial monitored | 28.50 s | — | Repair refused after multipart upload denial. [Result](../benchmarks/results/native-recovery-refused.json) |
| Standalone | 31.90 s | 67.34 s | Cut 4 read approved, then rollback to cut 2. [Result](../benchmarks/results/native-recovery.json) |
| Monitor validation | 32.53 s | 73.13 s | Cut 4 read approved, then rollback to cut 2. [Result](../benchmarks/results/native-recovery-monitored.json) |

Both completed drills closed the gap from two committed transactions to zero within the proven source head. Time-based RPO remains unknown. These observations describe the prepared fixtures and scripted response on one laptop.
