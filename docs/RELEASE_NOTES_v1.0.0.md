# AEGIS v1.0.0

**Proposed release notes for owner review.**

AEGIS is a Windows-native recovery verification lab for synthetic financial transaction data. It uses independently exported PostgreSQL audit evidence to select the latest provable Iceberg recovery cut in a declared candidate set. The lab follows PostgreSQL changes through Debezium, Kafka and Flink, then supports bounded replay into an isolated warehouse, an independent full-prefix check, explicit approval of a read-only manifest and rollback. Prometheus and Grafana expose recorded recovery state.

- **Restore experiment.** All 216 synthetic Iceberg combinations passed aggregate reconciliation. Of these, 210 contained invoice-level inconsistencies. The demonstrated mixed-version restore mismatched 999 of 1,000 invoices.
- **Verification benchmark.** Independent evidence accepted zero of six known-invalid instances at both tested scales. Clean-candidate medians were 63.8 ms at 1,000 invoices and 480.7 ms at 10,000 on the local Windows laptop. The 1,800 measured historical M7 executions and 60 warm-ups are retained.
- **Controlled recovery.** The native drill selected cut 2 after rejecting incomplete cut 4. Retry after interruption reconciled four existing writes, completed five commits and made zero new commits on repetition. The repaired cut 4 was independently verified, approved for reads and rolled back to cut 2.
- **Validation.** Independent re-audit of implementation commit 5d25ff430ae9b541d20d9a1f3d5b9792fb228b34 concluded PASS WITH LIMITATIONS and closed all eight original findings. All 67 local regressions passed, as did a separate native permissions test and hosted Windows portable CI with five expected native fixture skips.
- **Scope.** The lab shares one physical host and depends on protected source evidence, a trusted source and controlled recovery writer, pinned snapshots, declared candidates and retained replay inputs. Transport is at least once. Business writes remain held. Recovery used prepared fixtures, time-based RPO is unknown and 100,000 invoices were unmeasured. The project provides neither a production recovery guarantee nor regulatory certification.

[Windows quick start](https://github.com/saeed4mer/AEGIS#run-on-windows) · [Native runbook](https://github.com/saeed4mer/AEGIS/blob/main/docs/runbook.md) · [Benchmark evidence](https://github.com/saeed4mer/AEGIS/blob/main/docs/benchmarks.md) · [Independent re-audit](https://github.com/saeed4mer/AEGIS/blob/main/docs/FINAL_REAUDIT.md)
