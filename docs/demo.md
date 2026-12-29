# Three-minute interviewer walkthrough

Prepare the reports and tabs before the interview. The native source stream, restore fixtures, replay workspace and dashboard are staged in advance. Use the [Windows runbook](runbook.md) to produce fresh artifacts, or present the linked retained observations and identify their origin.

| Time | Show | Explain |
| --- | --- | --- |
| 0:00–0:45 | Run the [original probe](../README.md#run-on-windows). Point to AED 1,050,525.00, 999 mismatched invoices and the V5 fallback. | The aggregate total survives the mixed V6/V5/V6 restore because rearranged invoice values still sum to the same amount. The probe enumerates 216 synthetic combinations and finds 210 invoice-level failures. |
| 0:45–1:20 | Open the prepared partial assessment at bundles/partial/assessment.json. Compare rejected cut 4 with verified cut 2. | The tax table is incomplete at cut 4. Evidence of committed history, together with the three exact pins, establishes cut 2. [Partial restore evidence](M5_COMPLETION.md) |
| 1:20–2:20 | Show the recovery plan, interrupted attempt and final replay report, or follow the re-audit's native results. | Closed Kafka input supplies sequences 3 and 4. The injected interruption leaves an Iceberg commit without the corresponding ledger completion. Retry reconciles four writes and makes five commits. Repetition adds zero commits. An independent full-prefix check verifies repaired cut 4. [Interruption and recovery evidence](FINAL_REAUDIT.md#7-native-integration-and-permission-validation) |
| 2:20–3:00 | Show the checked read at cut 4 and rollback to cut 2. Open Grafana or the retained query evidence. | Approval changes the versioned read target. After rollback, Grafana can show verified 4 beside active 2, with business release held. A missing-evidence assessment adds a visible refusal. [Native activation record](../benchmarks/results/native-recovery-monitored.json), [Grafana query evidence](../benchmarks/results/monitor-validation.json) |

For follow-up discussion, open the [architecture diagram](../README.md#system-architecture) and point to the two separate inputs into recovery. The protected audit export supplies expected history, and the retained Kafka inputs supply replay payloads. The [benchmark comparison](benchmarks.md) quantifies the extra verification work on the two measured synthetic scales.

## Dashboard close-ups

After rollback the independently verified cut remains at 4. The versioned read pointer is back at 2.

![Grafana time series with verified cut 4 and approved read cut 2 after rollback](../assets/grafana-verified-active.png)

The retained assessments include one missing-evidence refusal and two uncertain execution reports. The [full operations dashboard](../assets/grafana-operations.png) shows business release held alongside the recovery state.

![Grafana panel showing one missing-evidence refusal and two uncertain executions](../assets/grafana-refusals.png)
