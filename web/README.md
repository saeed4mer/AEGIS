# AEGIS web

The landing page introduces the recovery story through a two-invoice illustration. `/explore` walks through that illustration and a separate recorded recovery in five steps. `/lab` prepares synthetic or imported invoices, seals their starting evidence, and runs native recovery experiments.

## Run locally on Windows

Use Node.js 20.19+ on the 20.x line, or Node.js 22.12+. From the repository root, run these commands in PowerShell.

```powershell
Set-Location web
npm.cmd ci
npm.cmd run dev
```

Open [the landing page](http://127.0.0.1:5173/) or [the guided tour](http://127.0.0.1:5173/explore). Vite prints the port it selects.

## Run dataset intake

In a second PowerShell terminal at the repository root, use the existing Python environment and Windows-native PostgreSQL tools.

```powershell
& .\.venv\Scripts\python.exe -m lab.ui3_intake
```

The service checks the bundled `.venv/pg-tools/pgsql/bin` and PostgreSQL on `PATH`. Set `AEGIS_PG_BIN` before starting it if the binaries are installed elsewhere. Vite proxies intake requests to `127.0.0.1:8873` in development and preview. Restart an already-running intake service after updating the checkout. To use another port, pass `--port` to the service and set `AEGIS_INTAKE_PORT` to the same value in the Vite terminal. Open [the recovery lab](http://127.0.0.1:5173/lab).

Generate a repeatable sample with an invoice count and seed, or upload a UTF-8 CSV and map its columns. The downloadable template uses these fields in order.

| Field | Format |
| --- | --- |
| `invoice_id` | Positive 64-bit integer. Reuse it across the lines of one invoice. |
| `line_number` | A consecutive integer starting at 1 for each invoice, up to 50. |
| `net_fils` | The line net amount in whole AED fils. |
| `tax_fils` | The invoice tax in whole fils, repeated on every line of the invoice. |
| `gross_fils` | The invoice gross in whole fils, repeated on every line of the invoice. |
| `currency` | `AED`. |

The sum of an invoice's line net amounts must equal 20 times its tax. Gross must equal net plus tax. The current format accepts one initial revision per invoice, up to 200 invoice IDs, 1,000 line rows, and 256 KiB per file.

Establishing source evidence starts one disposable PostgreSQL cluster in `runs/ui3-intake/<run-id>/source`. Each invoice goes through the existing transaction procedure, followed by the audit outbox export. The service stops PostgreSQL and reopens the sealed evidence to compare it with the source rows before publishing a receipt. The completed run retains the stopped source, audit files, and receipt under the ignored workspace. The run link can reopen the receipt after refresh. The raw CSV stays in browser memory and in the local intake request.

## Run a recovery experiment

Start the frontend and intake service as above. Install the pinned Windows native runtimes and build both Flink jobs as described in the [native runbook](../docs/runbook.md#native-services-and-builds). The lab checks for these runtimes before enabling recovery.

After sealing a generated dataset or uploaded CSV with at least two invoices, choose a failure under **Run a recovery experiment**.

- **Restore an older tax snapshot** restores the latest headers and lines with the preceding tax snapshot. The existing assessor tests both declared cuts. The existing replay engine can rebuild the last committed invoice revision from retained inputs, then independently check the repair.
- **Restore without source evidence** removes the audit manifests from the disposable restore's evidence bundle. The assessor reports that it cannot establish a verified cut when the evidence is unavailable.

Each experiment seeds a fresh PostgreSQL source with the sealed intake records and checks its independent audit export against the intake receipt. The existing Debezium, Kafka and Flink jobs build the stream and Iceberg history. Recovery runs after the primary services shut down. The retained input identifies every replayed revision and the report compares the affected invoice records in AED fils.

The completed report includes candidate verdicts, recovery cut, replay count, observed duration and business release status. The Iceberg commit count includes the starting prefix copied to the repair warehouse and the replayed revisions. Download the report as readable text or JSON. The browser reports eligibility for a separately approved read-only publication. The existing [native approval and rollback procedure](../docs/runbook.md#replay-approve-and-roll-back) remains the operator entry point.

Keep one native lab job running at a time. Close other native AEGIS service runs before starting an experiment because the Iceberg and SeaweedFS ports are fixed. The browser can reopen a saved run link. Reports stay under `runs/ui4-recovery/`, restored artifacts under `runs/m5-ui4-*/`, and repaired artifacts under `runs/m6-ui4-*/`.

If the lab shows **Checking the local intake service** for an extended period, check the intake terminal and retry the connection in the browser. If the browser says the native runtime is unavailable, check the pinned runtime directories and both Flink builds in the native runbook. A native run can take several minutes and continues while the browser reloads. Keep the intake terminal running until the report appears.

## Check a production build

```powershell
npm.cmd run build
npm.cmd run preview
```

The build writes static files to `dist/`. Vite preview serves `/explore` and `/lab` directly. A different local static host needs an HTML fallback to `index.html` and a same-origin proxy for `/api/intake`.

## Motion and artwork

Scrolling advances the illustration in either direction. The chapter links jump to individual beats. Reduced motion and short viewports use the same story in normal document flow with static illustrations. The split-path shield is an editable vector in `src/Shield.tsx`, with a small-size variant in `public/favicon.svg`.

## Guided tour sources

The two-invoice exercise uses the same illustrative records as the landing page. The next three steps display selected fields from the recorded partial restore and replay, including the difference between repaired history and the approved read target. The source links are available in the final step and collected in [`src/tour-evidence.ts`](src/tour-evidence.ts). The editable propeller baseball cap is drawn in [`src/explore.css`](src/explore.css).

## Backend checks for UI2

With the repository's Python environment and the installed native PostgreSQL binaries, the original probe reproduced 216 aggregate passes, 210 invoice-level inconsistencies, and the expected fallback. Portable regression ran 67 methods with 62 passes and five expected native-fixture skips. See the [Windows runbook](../docs/runbook.md#portable-regression) for the commands and fixture requirements.

## UI3 validation

The original probe and portable suite reproduced the UI2 baseline. Five focused intake tests cover repeatable generation, explicit column mapping, physical CSV row numbers, malformed input, invoice findings, and exact integer amounts. Local Chrome exercised an eight-invoice generated sample and a two-invoice, three-line CSV with renamed headers. Both runs produced sealed audit exports that were checked after the dedicated PostgreSQL clusters stopped. A duplicate invoice line, incorrect tax arithmetic, and conflicting column mappings were refused before any source writes.

## UI4 validation

| Local native experiment | Result | Elapsed |
| --- | --- | --- |
| Eight generated invoices with older tax snapshot | Cut 8 invalid, cut 7 selected, revision 8 replayed, repaired cut 8 verified | 210.46 s |
| Two mapped CSV invoices with older tax snapshot | Cut 2 invalid, cut 1 selected, revision 2 replayed, repaired cut 2 verified. Invoice 303's missing tax row was restored with 20 fils. | 192.38 s |
| Two mapped CSV invoices with missing audit evidence | Both candidates unverifiable and no recovery point selected | 170.50 s |

All three runs held business release. The elapsed values include local runtime startup and staging. Chrome checked live progress, concurrent submission rejection, saved reports, mobile record comparison, and text and JSON downloads. The original probe reproduced its baseline. Portable discovery recorded 67 passes and five fixture-dependent skips. Two focused adapter tests exercised delayed Kafka topic metadata and exact invoice comparison after a partial restore.

## UI5 validation

The [release checklist](../docs/RELEASE_CHECKLIST.md#local-ui5-validation) records the production-browser verification and the native checks, with steps to repeat them on the release candidate.
