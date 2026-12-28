# AEGIS project specification

## Purpose

After a data outage, a business may recover invoice totals, item details and tax from separately versioned tables. If their newest available versions differ, the totals can balance because invoice-level errors cancel out. AEGIS is intended to detect those faults, find the most recent point supported by independent evidence, and identify what needs repair before operations resume.

## M0 experiment

A snapshot is a saved version of one Iceberg table. The catalog tells the program where its metadata lives. The metadata links the snapshot to manifests, which list the underlying data files. The probe uses an in-memory SQLite catalog and local Parquet files in a temporary warehouse.

Each synthetic batch has 1,000 invoice headers, 2,000 line items and 1,000 tax records. A NumPy random generator with seed 123 reshuffles net amounts among invoice IDs while keeping the total fixed. The tax is a flat 5%. Calculations use integer fils, the smallest AED unit, and display gross totals in AED.

| Function | What it does |
| --- | --- |
| fixture | Builds headers, lines and tax for the supplied net amounts. Each invoice has two lines and one tax row. |
| run and its inner commit function | Generate each complete batch, write all three tables, tag their Iceberg snapshots and record each resulting snapshot ID. |
| read_snapshot | Reads an exact snapshot, sorts by invoice ID and line number, and checks the expected ID and line keys. |
| discrepancies | Checks gross equals net plus tax and net equals 20 times tax, first across the dataset and then separately for each invoice. |
| recover | Tries batches visible in all three tables, newest first, and returns the first batch whose rows exactly match the expected source rows in every table. It returns no choice if none can be verified. |

The probe reads six complete versions of each of the three tables. It tries all 216 combinations of the latest visible version per table. If a table is visible up to V5, for example, V1 through V5 are available for consideration. The exercise treats that version list as the model of delayed visibility. In the V6/V5/V6 branch, the highest batch shared across all three tables is V5. A batch still needs to match the separate source copy before the probe accepts it.

For batch 7, the probe swaps amounts between two invoice IDs consistently across all three tables. Each invoice still balances internally. The separately held expected source rows reveal the swap, so the probe falls back to batch 6. If the source map is empty, it returns no choice. The source map serves as a test oracle, a copy of the expected right answers generated before corruption and held apart from the tables being checked.

## Scope and limits

M0 is a fixed proof of concept. M1 provides the reusable verifier. M2 adds durable transaction evidence from PostgreSQL. Later milestones cover change ingestion, a separate recovery environment and repair planning or replay.

Snapshot visibility is modeled. The data files and snapshots are real local Iceberg objects. The experiment does not perform distributed replication or regional disaster recovery, measure failover or estimate how often these failures occur in real outages. Its source evidence is in memory, and the scenario covers a seeded synthetic fixture with one flat tax rate. It provides no UAE tax compliance or e-invoicing validation.

## M2 durable transaction evidence

The source stores each complete synthetic invoice revision and an audit outbox image in one PostgreSQL transaction. An independent account exports the committed audit history to immutable local files. A separate business read builds recovery snapshots. With PostgreSQL stopped, the verifier uses the exported history to construct the complete expected views for the cuts it evaluates. The [M2 architecture](docs/M2_ARCHITECTURE.md) defines the manifest, trust boundary and local reproduction steps.

## M3 business change stream

Debezium publishes invoice changes and transaction boundaries to Kafka. A local Flink job uses the PostgreSQL source identity, transaction ID and WAL positions to validate each revision before publishing it to Kafka. Snapshot reads form a separate baseline. The independent M2 history supplies the expected committed sequence and revision contents for offline comparison. [M3 architecture and verification](docs/M3_COMPLETION.md)

## M4 append-only invoice history

A second Flink job consumes validated Kafka revisions and appends invoice headers, lines and taxes to separately committed Iceberg tables. Each source revision retains stable row identities and integer fils. Recovery candidates pair a source/run sequence cut with three exact snapshots and bounded Kafka coverage. The verifier checks every historical row in the prefix against the independent M2 audit before projecting each invoice's latest state. [M4 architecture and verification](docs/M4_COMPLETION.md)
