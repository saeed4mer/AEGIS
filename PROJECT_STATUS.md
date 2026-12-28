# AEGIS project status

M3A is verified locally and ready for review at the model-switch checkpoint. PostgreSQL 17.12 streams the three business invoice tables through Debezium 3.4.3.Final and Kafka 4.1.1. The verification covered the initial snapshot, a live commit, rollback exclusion, worker resume and broker durability. The independent M2 export validated through cut 4 with PostgreSQL stopped.

- The [M3A checkpoint](docs/M3A_CHECKPOINT.md) records the tested Windows runtime, topic and event contract, restart evidence, resource usage and reproduction commands.
- The [CDC samples](docs/examples/m3a-cdc-events.json) include snapshot records and complete live transaction events across the four Kafka topics.
- All 29 approved regression tests passed before and after the M3A implementation.
- M3B awaits explicit authorization after the model switch.

M2 is approved and complete in `D:/AEGIS`. The AEGIS master conversation reviewed the milestone, and the project owner accepted it. PostgreSQL commits the business revision and its audit image together. A separate exporter publishes durable evidence that the verifier reads with the source stopped.

- All 29 tests passed. The 17 approved M0/M1 tests still cover all 216 original availability combinations and the unchanged Iceberg probe.
- The offline drill verified cut 3, rejected consistent corruption and complete invoice omission, refused certification without usable proof, and selected cut 2 when cut 3 lacked proof.
- The [M2 completion report](docs/M2_COMPLETION.md) records the actual outputs and test results. The [M2 architecture](docs/M2_ARCHITECTURE.md) covers the local setup and proof boundaries.
- The approved [M0](docs/M0_COMPLETION.md) and [M1](docs/M1_COMPLETION.md) reports and Git tags record the baseline. The `m2-complete` tag marks the approved M2 checkpoint.
