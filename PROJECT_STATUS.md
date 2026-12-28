# AEGIS project status

M1 is implemented in the local repository at `D:/AEGIS` and ready for review in the AEGIS master conversation. The Python and SQLite verifier reads named Iceberg snapshots, checks each invoice against independent evidence and reports the newest verified point with release held.

- All 216 original availability combinations produced the expected selections. The 210 mixed views failed invoice-level reconciliation, including 999 affected invoices in V6/V5/V6.
- The CLI selected V6 for clean recovery, V5 for mixed recovery, V6 after rejecting corrupted V7, and V2 for gapped history. It refused certification without evidence.
- The pinned Python 3.13.7 environment and both M0 regressions remain in use. The M0 probe retains its original SHA-256.
- The [M1 completion report](docs/M1_COMPLETION.md) records reproduction commands, design and observed results. The [M0 report](docs/M0_COMPLETION.md) preserves the experiment baseline.
- M2 is awaiting separate authorization.
