# AEGIS project status

M2 is implemented in `D:/AEGIS` and ready for review in the AEGIS master conversation. PostgreSQL commits the business revision and its audit image together. A separate exporter publishes durable evidence that the verifier reads with the source stopped.

- All 29 tests passed. The 17 approved M0/M1 tests still cover all 216 original availability combinations and the unchanged Iceberg probe.
- The offline drill verified cut 3, rejected consistent corruption and complete invoice omission, refused certification without usable proof, and selected cut 2 when cut 3 lacked proof.
- The [M2 completion report](docs/M2_COMPLETION.md) records the actual outputs and test results. The [M2 architecture](docs/M2_ARCHITECTURE.md) covers the local setup and proof boundaries.
- The approved [M0](docs/M0_COMPLETION.md) and [M1](docs/M1_COMPLETION.md) reports and Git tags record the baseline. M2 sign-off is pending master review.
