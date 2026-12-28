# Project AEGIS | M2 completion report

M2 is implemented and ready for master-conversation review. Real PostgreSQL invoice transactions created durable independent audit evidence, and the existing verifier selected an exact Iceberg recovery point after the dedicated primary database was stopped. All 29 tests passed, including the 17 approved M0/M1 regressions and 12 M2 tests.

## Implementation

- A PostgreSQL transaction writes one complete synthetic invoice revision and its full-image audit record. A transactional counter orders committed revisions within a run. Rollback preserves sequence continuity. Repeated requests return the original commit sequence, and conflicts raise an error.
- An audit-only account exports immutable JSON Lines and manifests to a directory separate from the primary and the recovery copies. The newest contiguous published manifest is the exporter checkpoint. The exporter checks for gaps, corruption and history drift before extending it.
- A separate read-only business account builds real Iceberg snapshots from the business tables. The offline adapter validates audit files and reconstructs the expected invoice view at the requested cut. M1 uses source, run and cut metadata to bind the evidence and exact Iceberg snapshots.
- The [architecture and runbook](M2_ARCHITECTURE.md) gives the schemas, trust model, installation, recovery and shutdown commands. The [README](../README.md#run-the-m2-offline-recovery-drill) gives the drill and test commands.

## Actual outage drill

The following output was captured on the Windows host with PostgreSQL 17.12 and Python 3.13.7. The preparer exited before fresh offline verifier processes ran. PostgreSQL was stopped, and the preparer confirmed that its loopback port was unreachable.

```text
PostgreSQL writes (1, True), retry (1, False), conflict rejected, partial write rolled back, next commits (2, True), (3, True)
Export checkpoint 2 -> 3, repeated export 3
Dedicated PostgreSQL stopped and loopback port 62069 unreachable
clean-offline | VERIFIED | selected 3 | cuts 3 VERIFIED | release HELD
consistent-corruption | INVALID | selected none | cuts 3 INVALID | release HELD
omitted-invoice | INVALID | selected none | cuts 3 INVALID | release HELD
missing-evidence | UNVERIFIABLE | selected none | cuts 3 UNVERIFIABLE | release HELD
corrupted-evidence | UNVERIFIABLE | selected none | cuts 3 UNVERIFIABLE | release HELD
older-proven-point | VERIFIED | selected 2 | cuts 3 UNVERIFIABLE, 2 VERIFIED | release HELD
```

The clean cut held invoices 101 and 202. Switching their IDs across all three tables preserved invoice totals and synthetic tax and produced `conflicting_amount` findings. Removing all records for invoice 202 preserved internal arithmetic and produced `missing_invoice` for 202. The evidence refusal cases identified an absent manifest prefix and a SHA-256 mismatch, respectively. With evidence through cut 2, the verifier recorded cut 3 as unavailable and verified cut 2.

The exporter sealed two ranges, `1..2` and `3..3`. The first held 2 transaction images, 2 headers, 4 lines and 2 tax records. The second held 1 image, 1 header, 2 lines and 1 tax record. A separate exporter CLI invocation using the auditor-only credential file also returned checkpoint `3`. After a second shutdown, the six offline results repeated with the read-only SQLite catalog.

The raw reports and manifests from this run are under the ignored local directory `runs/m2-offline`. Source UUID `601129c7-0f1d-4756-a2b3-ddd90a915fb3` and run UUID `d45c8439-6d72-4c72-89d3-20d63c3153f8` appear in the manifests and snapshot provenance. The output directory also holds the dedicated stopped cluster and its local credentials.

## Regression and integration results

| Check | Observed result |
| --- | --- |
| Before implementation | All 17 approved tests passed in 35.941 seconds. The original probe again reported zero incorrect choices across 216 combinations. |
| Complete runs | All 29 tests passed in 139.955 seconds and again in 114.495 seconds on the committed implementation. The 216-combination check and both original M0 tests passed. |
| PostgreSQL | Real sessions verified atomic visibility, explicit and partial rollback, continuous sequencing, request idempotency, conflict rejection, one revision per transaction, and role privileges. |
| Evidence | Real committed rows verified historical projection, empty attestation, interruption before manifest publication, retry idempotency, checksum and count checks, gaps and overlaps, source drift, run and schema binding. |
| Recovery | Genuine Iceberg snapshots verified metadata binding, whole-invoice omission and the six offline decisions. A test connection to the stopped database failed before the verifier subprocesses ran. |
| Environment | `pip check` reported no broken requirements. The untouched M0 probe SHA-256 remains `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`. |

## Environment and limits

Docker Desktop's engine was unavailable and no native PostgreSQL installation was detected on PATH. The lab used the official EDB portable binaries with no service registration, bound to IPv4 loopback with 12 connection slots and 32 MiB shared buffers. A spot check after startup measured 16.1 MiB resident working set for the PostgreSQL parent process. This measurement covers one process and is separate from total cluster memory.

The stopped demonstration cluster, configuration and logs used approximately 47.5 MiB of file contents. The clean SQLite/Iceberg recovery copy used 100,345 bytes and the two published evidence ranges and manifests used 1,786 bytes. The extracted runtime binaries and support files used approximately 136.6 MiB. These figures exclude the ZIP download and the Python environment.

The outbox stores typed columns and an ordered line array, serialized as a full JSON image at export. The range size follows the selected export cut, and the laboratory exporter reads the full prefix on each run to detect drift. The checkpoint is derived from validated manifests. The first Windows smoke attempt exposed a PostgreSQL launcher pipe that stayed open in the child process. Redirecting command output to a local log resolved it before the recorded drill and integration checks.

Database, evidence and Iceberg files occupied separate directories on one local drive. The drill establishes that the evidence survives process exit and a dedicated PostgreSQL outage. Physical loss of the laptop can destroy all copies. Checksums catch byte changes under the assumed trust boundary. A privileged source modification or coordinated rewriting of evidence and manifests falls outside that trust model. Production throughput, power-loss behavior and tax compliance remain outside the measured scope.

The approved `m0-complete` and `m1-complete` tags remain the baseline checkpoints. This report is the handoff for M2 review and sign-off.
