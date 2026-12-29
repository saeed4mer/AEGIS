# Architecture decision records

| Decision | Chosen design and trade-off |
| --- | --- |
| Gap-free source sequence | Use a locked PostgreSQL per-run counter and a transactional outbox. The application can prove the next committed business revision even after rollback. The counter serializes writers within a run. [Source design](M2_ARCHITECTURE.md) |
| Independent evidence | Retain full audit images through a dedicated auditor identity. Using the same downstream tables as both data and proof would let coordinated loss or corruption pass. Exporting and checking a full prefix adds storage and compute. [Evidence model](M2_ARCHITECTURE.md) |
| Offset-addressable transport | Retain Debezium table and boundary events in Kafka. Declared offsets give comparisons and replay a reproducible input scope. A single local broker and finite retention constrain what can be recovered. [CDC checkpoint](M3A_CHECKPOINT.md) |
| Recoverable assembly | Use Flink keyed state to group a transaction's pieces across topics. Checkpoints preserve incomplete assembly through an interruption. At-least-once delivery requires stable identities and duplicate or conflicting-input checks. [Restart evidence](M3_COMPLETION.md) |
| Exact Iceberg history | Append historical revisions and bind each candidate to three table snapshots. This retains superseded revisions and handles independent table commits. Restore proof depends on retaining the catalog metadata and objects behind those snapshots. [Iceberg writer and proof](M4_COMPLETION.md) |
| Bounded candidate search | Evaluate declared candidates newest first and require complete proof. An older proved candidate can be selected when a newer one is damaged. Unreadable or missing proof can make a search inconclusive. [Assessment contract](M5_COMPLETION.md) |
| Reconcile physical writes on retry | Use a local SQLite ledger for intent, observed commits and reports. An Iceberg write and a ledger entry cannot commit atomically together, so retry inspects the physical warehouse before deciding whether to write. This assumes a controlled local writer. [Recovery implementation and runbook](M6_COMPLETION.md) |
| Snapshot-bound read approval | Require fresh proof for the exact target and an explicit operator decision. Switch the versioned manifest pointer in one ledger transaction and revalidate on checked read or rollback. Missing snapshots or stale proof can prevent activation. [Re-audit of the approval path](FINAL_REAUDIT.md#5-independent-adversarial-reproduction-results) |
| Read-only observability | Serve retained artifacts and ledger observations to Prometheus and Grafana. Operators can see verified and active cut divergence, age and refusals. The exporter can report a stale artifact while it is being scraped successfully. [Monitoring runbook](runbook.md#monitoring) |

The [original ADR record](M7_ADRS.md) preserves the alternatives, projected bottlenecks and revisit criteria recorded during development.
