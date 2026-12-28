# AEGIS handoff

M2 is approved and complete at `m2-complete`. The AEGIS master conversation reviewed the [M2 completion report](docs/M2_COMPLETION.md), and the project owner accepted the milestone. The [README](README.md) reproduces the six outage scenarios and the complete regression suite. The [M2 runbook](docs/M2_ARCHITECTURE.md) covers PostgreSQL setup, isolated accounts, export and shutdown.

The handoff between the committed source and recovery consists of a trusted source/run identity, a contiguous prefix of outbox manifests, and exact snapshot IDs for complete business views. The M2 adapter reconstructs expected rows at a source commit cut and checks the matching snapshot provenance before using M1. A later consumer must preserve the commit-to-snapshot mapping. All current stores share the laptop's failure domain.

The [M0](docs/M0_COMPLETION.md) and [M1](docs/M1_COMPLETION.md) reports preserve the approved baseline. M3 requires separate authorization.
