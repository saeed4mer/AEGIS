# AEGIS architecture decisions

These records summarize approved decisions from M0–M6. The 10× bottlenecks below are engineering projections. The benchmark only measures the workloads named in its report.

## ADR 1 · Gap-free committed sequence

The recovery cut needs a stable order across invoice revisions. PostgreSQL allocates a sequence from a transactionally locked per-run counter and writes business rows and audit together. Ordinary sequences can leave rollback gaps. WAL coordinates supply transport order but do not directly supply the lab's committed business cut. The counter adds write serialization. A client that bypasses the writer or diverges from the source identity invalidates that assumption. At 10× concurrent writes, expect contention on the run counter. Revisit when measured counter lock waits dominate commit latency. [M2 architecture](M2_ARCHITECTURE.md)

## ADR 2 · Independent source evidence

Invoice-level consistency cannot prove correctness after a balanced value swap or complete omission. Export a contiguous full-image outbox via a dedicated auditor account and publish the manifest after the data. Using downstream business tables, Kafka or the recovery writer as sole evidence would let a common defect agree with itself. Durable audit copies and validation add storage and scan work. Missing files, broken checksums and unknown coverage can prevent certification. The source writer and audit preservation remain trust assumptions. At 10× history, expect full-prefix export and reconstruction memory to rise. Revisit when export time exceeds the audit freshness objective or verifier RSS approaches the host budget. [M2 architecture](M2_ARCHITECTURE.md)

## ADR 3 · Transaction-aware CDC and Kafka

Debezium emits table changes and boundaries. Kafka retains event offsets for restart, independent stream inspection and scoped redrive. Batch polls or treating each table stream as complete would lose transaction membership and the bounded replay input. A single local broker keeps the lab small and leaves retention and host loss as failure conditions. Missing boundaries, insufficient retention and unresolved DLQ scope stop verification or replay. At 10× input, expect offsets to approach retention fences during a prolonged pause. Revisit when consumer lag and recovery duration consume the retained window. [M3 report](M3_COMPLETION.md)

## ADR 4 · Flink keyed assembly

Flink groups by source transaction identity, checks transaction membership and writes a validated revision with stable identity. Checkpoints preserve buffered state across worker interruption. In-process assembly without recoverable state loses the incomplete transactions on restart. The approved at-least-once transport needs stable identities and duplicate checks. Missing or conflicting input, expired transactions and unavailable checkpoints require refusal or scoped quarantine. At 10× outstanding events, expect keyed state and checkpoint duration to grow. Revisit when checkpoint duration approaches its configured interval or normal transactions begin expiring. [M3 report](M3_COMPLETION.md)

## ADR 5 · Iceberg history and native storage

Write append-only revisions to three independently committed Iceberg tables. Pin exact table UUIDs, schema and snapshot IDs. Current-state upserts would erase superseded revisions and global time-based guesses cannot identify three exact snapshots. The tested SeaweedFS S3 gateway and Iceberg REST catalog run natively in separate configured instances. Compose and the guide's catalog suggestion were considered. Docker engine availability led to the approved native substitution. Partial commits, expired snapshots, missing objects and catalog/storage loss can invalidate a candidate. At 10× writes, expect manifest walk and small-file pressure. Revisit when file count and snapshot scan time dominate recovery or maintenance cannot preserve pinned snapshots. [M4A checkpoint](M4A_CHECKPOINT.md), [M4 report](M4_COMPLETION.md)

## ADR 6 · Newest-first exact recovery search

Search declared candidates newest-first and select the first full proved prefix. Aggregate-only checks and the latest visible snapshots can accept inconsistent or corrupt data. Pin every role, validate provenance and evidence bounds, compare historical identities and amounts, then project the latest invoice views. A damaged newer candidate can make search more expensive. An incomplete search holds certification. At 10× history or candidate count, expect repeated exact prefix scans to dominate. Revisit when bounded search exceeds the experimental read recovery objective on repeatable fixtures. [M5 report](M5_COMPLETION.md)

## ADR 7 · Ledger, operator approval and read-only rollback

Replay writes are separate from recovery evidence. SQLite records intent, observed writes, attempts, reports and atomic activations. Retry reconciles already committed snapshots against the expected write units. A fresh independent check and an explicit approval are required to change the versioned read manifest. Automatic pointer updates or restoring original mutable tables would skip review or contaminate the original target. Missing proof, unknown ancestry, a competing writer or an expired snapshot can block approval or rollback. At 10× work, expect repeated full-table reconciliation and approval revalidation to dominate. Revisit when repair or revalidation consistently exceeds the experimental objective. [M6 report](M6_COMPLETION.md)
