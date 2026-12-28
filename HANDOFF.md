# AEGIS handoff

M4A is at the model-switch checkpoint. Read the [M4A checkpoint](docs/M4A_CHECKPOINT.md) for the native SeaweedFS startup and verified Java/Python restart drill. The catalog and S3 object store share one persistent local service. The `s3://aegis-history` warehouse is reserved for M4B and the disposable writes are in `s3://aegis-m4a-probe`. The [version 1 Iceberg schemas](aegis/lakehouse_schema.py) carry source and run IDs, committed sequence, invoice and revision identities, stable row keys and integer fils.

After the model switch and explicit M4B authorization, start with the separately bounded M3 baseline and live Kafka revisions. Track physical snapshot IDs separately per table. Validate the complete logical source prefix against the independent M2 evidence before projecting latest invoice state. Release remains HELD.

M3 is approved and complete at `m3-complete`. The AEGIS master conversation approved the [M3 completion report](docs/M3_COMPLETION.md), which covers the build, deployment, evidence checks and recovery results. The final run is stopped under `runs/m3-b4`. Its `m3-results.json` identifies the source, run, checkpoints and resource sample. The separate `flink-continuous.log`, `flink-before-interruption.log` and `flink-restored.log` files show which inputs the job processed in each phase.

For the measured cut, sequence 1 requires the snapshot baseline. Sequences 2–4 have validated live envelopes. Read the `.baseline`, `.revisions` and `.dlq` topics together when reviewing coverage. The separate `.drill` namespace contains controlled tests. Delivery is at least once. Use the source/run/sequence key and verify the payload before accepting a repeat. A conflicting record after publication requires investigation. The M3 deliverable ends at Kafka.

M3A was approved at `bed84c1`. The [M3A checkpoint](docs/M3A_CHECKPOINT.md) records the original CDC results, runtime versions, commands and measured limits. The original verification run is under `runs/m3a-verify-04`. Use its `m3a-lab.json` for local ports and source identity, and the [captured samples](docs/examples/m3a-cdc-events.json) for the actual record shape.

The PostgreSQL connector embeds different WAL positions in row and boundary IDs for the same XID. Use the source scope and preserve WAL positions when matching records. Snapshot reads have their own markers and no streaming transaction metadata. Each topic has an independent Kafka partition and offset. The auditor still reads the independent PostgreSQL outbox and writes durable evidence through the existing M2 exporter.

M2 is approved and complete at `m2-complete`. The AEGIS master conversation reviewed the [M2 completion report](docs/M2_COMPLETION.md), and the project owner accepted the milestone. The [README](README.md) reproduces the six outage scenarios and the complete regression suite. The [M2 runbook](docs/M2_ARCHITECTURE.md) covers PostgreSQL setup, isolated accounts, export and shutdown.

The handoff between the committed source and recovery consists of a trusted source/run identity, a contiguous prefix of outbox manifests, and exact snapshot IDs for complete business views. The M2 adapter reconstructs expected rows at a source commit cut and checks the matching snapshot provenance before using M1. A later consumer must preserve the commit-to-snapshot mapping. All current stores share the laptop's failure domain.

The [M0](docs/M0_COMPLETION.md) and [M1](docs/M1_COMPLETION.md) reports preserve the approved baseline.
