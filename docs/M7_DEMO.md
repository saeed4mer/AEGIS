# Three-minute demo and study notes

Prepare the native M5 all-scenario run, start monitoring if used, and save one M7 native drill with `--rollback`. Setup, downloads and preparation are outside the three minutes. Keep the live probe ready, and open the saved M5 and M6 JSON reports before presenting. [Windows runbook](M7_OPERATIONS.md)

| Time | Show and explain |
| --- | --- |
| 0:00–1:00 | Run `& .venv/Scripts/python.exe lab/iceberg_restore_probe.py`. Point to AED 1,050,525.00, 999 invoice mismatches for V6/V5/V6 and the V5 fallback. Across all 216 constructed combinations, 210 offset their errors at the portfolio level. Batch 7 demonstrates a balanced swap across all tables. |
| 1:00–2:00 | Open M5 `bundles/partial/assessment.json`. Compare invalid cut 4 with independently verified cut 2. Open `bundles/wrong-invoices/assessment.json` to show the independent identity check. Use `python -m lab.m2_demo` with the arguments in the README before the demo if you want a saved complete-omission report. |
| 2:00–3:00 | Open `timed-drill.json` and the repaired and starting reports. Trace retained Kafka sequences 3–4, exact repaired history, approved checked read at cut 4, and rollback to cut 2. Open M5 `missing-evidence/assessment.json` to show refusal. If Grafana is running, show the distinct verified and active lines and the held business-release tile. |

## What to study

- [Original experiment](../lab/iceberg_restore_probe.py) and [record checks](../aegis/validation.py). Portfolio sums lose invoice identity. Joining by invoice catches offsetting table mismatches. Every table can still agree on the same wrong assignment or omit a complete invoice.
- [Source transaction](../aegis/m2/source.py) and [outbox exporter](../aegis/m2/exporter.py). The source's separately sealed committed history shows what got omitted or changed downstream.
- [Flink assembly](../flink/src/main/java/aegis/Assemble.java) and [history writer](../lakehouse/stream/src/main/java/aegis/history/HistoryJob.java). Kafka supplies retained offset-bounded inputs. Flink buffers the pieces of each transaction and uses checkpoints for restart. The three table commits can advance unevenly.
- [History verification](../aegis/history.py) and [restored inventory verification](../aegis/recovery.py). An exact snapshot identity ties each table scan to the approved metadata and files. The verifier checks the full prefix, including superseded revisions.
- [Replay](../aegis/replay.py) and [ledger](../aegis/replay_ledger.py). Replay starts from the verified pins, increments through the closed input and records intent, observed snapshot identities, completion and assessments. A retry checks the physical state before appending. Approval records which whole read manifest users may open after a fresh proof check.
- [Benchmark](M7_BENCHMARKS.md). Describe the tested deterministic scenarios and local timings. The experiments do not estimate outage probabilities, production throughput or recovery after physical loss of the laptop. Publishing a read manifest leaves write release held.
