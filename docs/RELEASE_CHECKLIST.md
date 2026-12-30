# AEGIS v1.0.0 release checklist

The release candidate is the Windows-native lab and its browser interface. The original experiments, benchmark results, and independent re-audit remain available from the [project README](../README.md).

## Verify the browser journey

1. Follow the [browser setup](../web/README.md) and [native runtime instructions](runbook.md#native-services-and-builds). Build the frontend and open the production preview with the local intake service running.
2. Open the landing page, scroll to the invoice mismatch, then select **Explore AEGIS**. Take the guided tour. Compare the two illustrative invoices, then follow the separately labeled recorded recovery. Choose **Try AEGIS for yourself** at the end.
3. In the lab, upload the [three-invoice release example](examples/release-invoices.csv). Map **Invoice reference**, **Position**, **Line amount**, **Invoice VAT**, **Invoice total**, and **CCY** to the corresponding invoice fields. Validate the dataset. It has five invoice lines and no findings.
4. Select **Establish source evidence**. Wait for the sealed receipt through revision 3, then choose **Restore an older tax snapshot** and run the experiment.
5. Check that cut 3 is rejected, cut 2 is selected, revision 3 is replayed, and repaired cut 3 is independently verified. In the comparison for invoice 4103, tax is 50 fils in the original, missing in the restore, and 50 fils after repair. Download the text and JSON reports.
6. Reopen the saved report URL on a narrow screen. With reduced motion enabled, make sure the landing and tour remain readable and that the report table can scroll horizontally within its own region.
7. Run **Restore without source evidence** with the same sealed dataset. Verify that the report selects no cut and performs no replay. Confirm business release is **HELD** in both results.
8. Check rejection early in intake by duplicating a line in the example or changing an invoice gross amount. Confirm the lab identifies the affected CSV line and disables **Establish source evidence**.

## Verify the native engine

- Run the [original probe and portable suite](../README.md#run-on-windows). Use the local PostgreSQL binaries and pinned Python dependencies. Record the count of fixture-dependent skips.
- Exercise interruption and retry in a disposable replay workspace. The [native operator procedure](runbook.md#replay-approve-and-roll-back) covers the dry run, replay, checked read and rollback. The [existing native regression](../tests/test_m6.py) also checks an interruption after a physical header commit and verifies the resulting ledger reconciliation.
- Run `npm ci` and `npm run build` in `web/`. The [quality workflow](../.github/workflows/quality.yml) runs a frontend build and the separate Windows Python regression job.

## Local UI5 validation

The production build passed from a clean `npm ci` on Windows with Node 24. Chrome followed the landing page and guided tour through CSV upload, rejected invalid rows before sealing, and reopened the recovery run while it was in progress. A second submission received HTTP 409 while that run was active. Both report formats downloaded successfully. Chrome also verified keyboard navigation, reduced motion, and a 390 px viewport with the comparison table scrolling within its own region.

| Native run from the three-invoice CSV | Observed outcome | Elapsed |
| --- | --- | --- |
| Older tax snapshot | Rejected cut 3, selected cut 2, replayed revision 3 and independently verified repaired cut 3. Invoice 4103 recovered its missing 50-fils tax row. | 208.71 s |
| Missing source evidence | Returned `UNVERIFIABLE`, selected no cut and performed no replay. | 160.16 s |

Both runs held business release. Elapsed times include native runtime startup and staging.

In a separate native drill, interruption after the revision 3 header commit left the result `UNVERIFIABLE` and kept cut 2 active. Retry reconciled four writes and made two new commits. Repeating the retry made zero new commits. Explicit read-only approval advanced the active cut to 3, a checked read matched the repaired invoices, and rollback restored cut 2. Business release remained `HELD`.

The unchanged Iceberg probe reproduced 216 aggregate passes, 210 invoice-level inconsistencies and the expected fallback. Portable regression recorded 69 passes and five fixture-dependent skips. Hosted quality gates are pending on the final release commit.

## Prepare publication

- Review the final source diff and synthetic example. Keep native runtime binaries, credentials, run workspaces, local logs and generated datasets outside the release.
- Once the owner has reviewed and pushed the candidate, check both hosted quality gates on that commit. Record the exact candidate SHA and check that the release tag is available.
- Use the [v1.0.0 release notes](RELEASE_NOTES_v1.0.0.md) when drafting the release on the approved commit. The owner approves tagging and publication.
