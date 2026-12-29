# AEGIS architecture

```mermaid
flowchart LR
  subgraph Source["Source · PostgreSQL"]
    Tx["Gap-free committed invoice revision"]
    Business["Headers, lines and tax"]
    Audit["Transactional audit outbox"]
    Tx --> Business
    Tx --> Audit
  end
  subgraph Streaming["Native streaming · Java processes"]
    CDC["Debezium / Kafka Connect"]
    Topics["Kafka table and transaction topics"]
    Assembly["Flink keyed assembly"]
    Revision["Kafka baseline and validated revision topics"]
    DLQ["Kafka DLQ / writer quarantine"]
    Writer["Flink history writer"]
    CDC --> Topics --> Assembly --> Revision --> Writer
    Assembly --> DLQ
    Writer --> DLQ
  end
  Business --> CDC
  Audit --> Export["Separate auditor export"] --> Evidence["Sealed M2 evidence files"]
  Writer --> Primary["Primary · SeaweedFS S3 + Iceberg REST"]
  Primary -->|Pinned copies and mapping| Restored["Restored · separate SeaweedFS instance"]
  Revision --> Capture["Closed Kafka capture"]
  DLQ --> Capture
  Restored --> Verify["M5 exact-prefix verifier"]
  Evidence --> Verify
  Capture --> Verify
  Verify --> Plan["M6 recovery planner"]
  Capture -->|Replay write input| Replay["Isolated replay writer"]
  Plan --> Replay
  Replay <--> Ledger["SQLite replay ledger"]
  Replay --> Repaired["Repaired · separate SeaweedFS instance"]
  Repaired --> Recheck["Independent full-prefix recheck"]
  Evidence --> Recheck
  Capture --> Recheck
  Recheck --> Approve["Operator approval or rollback"]
  Approve --> Ledger --> Manifest["Versioned read-only manifest"]
  Verify -.-> Exporter["Read-only metrics exporter"]
  Ledger -.-> Exporter
  Exporter --> Prometheus --> Grafana
```

The outbox and business rows commit in the same source transaction. Exporter access and the retained files are separate from Debezium, Kafka, Flink and the recovery writer. The repaired warehouse receives write payloads from the closed Kafka capture and verifies each historical row against M2 evidence. Kafka capture metadata and DLQs also constrain the proof. Approval revalidates exact snapshots before committing one manifest pointer. Business release stays held.

The primary, restored and repaired warehouses have distinct ports, directories and credentials. The recovery drill shuts the primary down and checks isolation before verifying restored data. All three warehouses, the ledger and evidence share one laptop and physical storage failure domain. The pinned Windows-native configuration uses SeaweedFS's Iceberg REST catalog and S3 gateway with Apache Iceberg format v2. The guide's Compose plan and alternate catalog were superseded by the M4A approval. Invoice reconciliation runs in Python and SQLite. The reviewed repository has no dbt models, profiles or execution step.

- Source and trust model. [M2 architecture](M2_ARCHITECTURE.md)
- Stream transaction and restart behavior. [M3 report](M3_COMPLETION.md)
- Storage and full historical proof. [M4 report](M4_COMPLETION.md)
- Isolation, repair and approval. [M5 report](M5_COMPLETION.md), [M6 report](M6_COMPLETION.md)
- Architecture decisions and operations. [ADRs](M7_ADRS.md), [runbook](M7_OPERATIONS.md)
