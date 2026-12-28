# AEGIS handoff

M5 is ready for master review. The verified run is `runs/m5-full-03` with recovery UUID `20f4c272-f5c0-48d0-b4ad-df2e07461102`. The per-scenario assessments under `bundles/` record the exact recovery snapshot IDs, outage checks and evidence coverage. The clean case verified cut 4, and the partial case rejected cut 4 and selected cut 2 while the primary was offline. Retain the prepared inventory, original audit artifacts and closed Kafka captures with the recovery warehouse. Use the documented recovery-only `reopen` command to repeat an assessment after the dedicated services stop. Release remains HELD. [M5 completion report and runbook](docs/M5_COMPLETION.md)

M4 is approved and complete at `m4-complete`. The AEGIS master conversation approved the milestone. The [completion report](docs/M4_COMPLETION.md) documents the native pipeline, exact snapshot inventory, controlled interruption, and offline verification. The business tables live in `s3://aegis-history` under `invoice_history`. The approved [M4A runbook](docs/M4A_CHECKPOINT.md) covers starting the SeaweedFS service.

The recorded runs are under `runs/m4-continuous` and `runs/m4-staged-final`, with independent staged evidence under `runs/m4b-source/evidence`. Finalization verified the saved integration results and reopened the exact staged snapshots at cut 4. The partial-commit report records why cut 4 failed and which cut 2 snapshots verified.

Retain the writer's original job configuration and complete checkpoint directories, the closed Kafka capture, the independent M2 export, and the three pinned table snapshots for each candidate. A candidate identified only by the latest invoice view is insufficient. Each table must prove its piece of the complete source prefix, and unresolved conflicts must be included in the review. Release remains HELD.

M3 is approved and complete at `m3-complete`. The AEGIS master conversation approved the [M3 completion report](docs/M3_COMPLETION.md), which covers the build, deployment, evidence checks and recovery results. The final run is stopped under `runs/m3-b4`. Its `m3-results.json` identifies the source, run, checkpoints and resource sample. The separate `flink-continuous.log`, `flink-before-interruption.log` and `flink-restored.log` files show which inputs the job processed in each phase.

For the measured cut, sequence 1 requires the snapshot baseline. Sequences 2–4 have validated live envelopes. Read the `.baseline`, `.revisions` and `.dlq` topics together when reviewing coverage. The separate `.drill` namespace contains controlled tests. Delivery is at least once. Use the source/run/sequence key and verify the payload before accepting a repeat. A conflicting record after publication requires investigation. The M3 deliverable ends at Kafka.

M3A was approved at `bed84c1`. The [M3A checkpoint](docs/M3A_CHECKPOINT.md) records the original CDC results, runtime versions, commands and measured limits. The original verification run is under `runs/m3a-verify-04`. Use its `m3a-lab.json` for local ports and source identity, and the [captured samples](docs/examples/m3a-cdc-events.json) for the actual record shape.

The PostgreSQL connector embeds different WAL positions in row and boundary IDs for the same XID. Use the source scope and preserve WAL positions when matching records. Snapshot reads have their own markers and no streaming transaction metadata. Each topic has an independent Kafka partition and offset. The auditor still reads the independent PostgreSQL outbox and writes durable evidence through the existing M2 exporter.

M2 is approved and complete at `m2-complete`. The AEGIS master conversation reviewed the [M2 completion report](docs/M2_COMPLETION.md), and the project owner accepted the milestone. The [README](README.md) reproduces the six outage scenarios and the complete regression suite. The [M2 runbook](docs/M2_ARCHITECTURE.md) covers PostgreSQL setup, isolated accounts, export and shutdown.

The handoff between the committed source and recovery consists of a trusted source/run identity, a contiguous prefix of outbox manifests, and exact snapshot IDs for complete business views. The M2 adapter reconstructs expected rows at a source commit cut and checks the matching snapshot provenance before using M1. A later consumer must preserve the commit-to-snapshot mapping. All current stores share the laptop's failure domain.

The [M0](docs/M0_COMPLETION.md) and [M1](docs/M1_COMPLETION.md) reports preserve the approved baseline.
