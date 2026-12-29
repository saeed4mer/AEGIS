# AEGIS audit remediation

29 December 2026 · Windows local lab · **Business release HELD** · Independent re-audit pending

The audited implementation was `2759a0122d44d3c16bfd32499d3da62250ca62ca`. At entry `main`, `origin/main` and peeled `m7-complete` all matched. The only untracked file was the [independent report](FINAL_TECHNICAL_AUDIT.md). This working tree addresses C01, C02, H01, M01–M04 and L01 only. No milestone, release, tag, commit, push or historical measurement was added or changed.

The original counterexamples no longer certify or serve the wrong data in the local controls. Both hosted runs on the audited SHA failed. A new hosted result and independent acceptance remain outstanding.

## Closure matrix

| Finding | Severity | Original defect reproduced | Correction implemented | Regression passed | Native validation | Remaining limitation | Closure status |
|---|---|---|---|---|---|---|---|
| C01 | Critical | Yes, cut 4 with version 2 proof | Fresh winner, complete mapping and report checks | Yes | Native restore and replay | Controlled writer and trusted inventory | REMEDIATED — locally verified |
| C02 | Critical | Yes, 303 → 304 still certified | Frozen baseline and scoped rechecks | Yes | M4 CLI, M5 evaluator, M6 plan | Closed input is attested | REMEDIATED — locally verified |
| H01 | High | Yes, served 99 | Atomic lookup, digest and report binding | Yes | Checked read and rollback | Local state trust, legacy migration | REMEDIATED — locally verified |
| M01 | Medium | Yes, mixed result INVALID | Shared terminal precedence | Yes | Native mixed baseline, synthetic orderings | Declared candidates only | REMEDIATED — locally verified |
| M02 | Medium | Yes, unrelated replacement RESOLVED | Check source events, delivery, result and audit | Yes | Fresh Kafka and Flink expiry and redrive | Specific two-delivery drill | REMEDIATED — locally verified |
| M03 | Medium | Original grants confirmed | Scoped S3 and REST reader | Yes | Disposable deny and allow tests | Shared Windows user and host | REMEDIATED — locally verified |
| M04 | Medium | Both authenticated failures confirmed | PostgreSQL launch directory and staged diagnostics | Local only | Local PostgreSQL | Owner push and hosted result pending | PARTIALLY VERIFIED |
| L01 | Low | Disposable sentinels and failure controls | Fresh paths and staged publication | Yes | 60-sample Windows check | No historical retiming | REMEDIATED — locally verified |

These are engineering assessments for review. Only the independent re-audit can close findings.

## Changed files

| Scope | Paths |
|---|---|
| History, selection and approval | `aegis/history.py`, `aegis/history_coverage.py`, `aegis/m3.py`, `aegis/recovery.py`, `aegis/replay_plan.py`, `aegis/replay_ledger.py`, `lab/m4b_stream.py`, `lab/m6_recovery.py` |
| Recovery access and redrive | `lab/m4a_services.py`, `lab/m5_demo.py`, `lab/m7_history_comparison.py`, `aegis/redrive.py`, `lab/m6_redrive.py` |
| CI and measurement | `.github/workflows/quality.yml`, `lab/aegis_postgres.py`, `lab/m7_benchmark.py`, `lab/m7_publish_benchmarks.py` |
| Regressions | `tests/test_m6.py`, `tests/test_remediation.py`, `tests/native_permissions.py` |
| Documentation | `README.md`, `docs/M7_BENCHMARKS.md`, `docs/M7_OPERATIONS.md`, `docs/AUDIT_REMEDIATION.md` |

## Evidence locations and controls

All new results are private, ignored local files in `D:\AEGIS\runs\fix01` (A) and `D:\AEGIS\runs\fix02` (B). Keep them private because service directories include credentials. A contains the pre-fix and initial post-fix work. B contains the final source copy and final checks. Each copy used the pinned repository interpreter, local PostgreSQL tools and a separate copy of the installed SeaweedFS 4.59 executable and M5 fixture. Each M6 attempt used a new workspace. Native drills ran serially. The recovery lifecycle needs its source and destination stores online together.

The original `runs/final-audit` files were read only. I inspected `challenge.py`, `fence.py`, `crosscheck.py`, their logs and the associated capture, report and ledger evidence. I copied the two challenges and adjusted their workspace guard in A. The original challenge deliberately damages its own disposable ledger. Neither it nor the auditor's damaged database supplied a healthy fixture. A separate clean run supplied the corrected approval control. A's `baseline.log` and `fence.log` record the pre-fix behavior. `post.py`, `post.log`, `check_fence.py`, `fence-post.log` and `fence-post/` record the corrected controls. A's `before-tests/` also holds a Git archive of the audited source and negative test logs. Against the audited code, the active-read, same-report substitution, mixed-verdict, PostgreSQL cwd and output tests failed. The first sentinel mock also reached JSON serialization and the later M4 interruption escaped the old search. Both negative runs were retained.

## Findings and changes

### C01 · Starting candidate and publication

The old planner looked up pins by a saved scalar and separately stopped at the first successful verification. In A the rejected newer tax table held sequences 1–2. With only `selected_cut` changed, approval advertised 4, physical counts were 4/9/2 and the projection had two headers. The assessment version was 2.

`lab/m6_recovery.py` now reuses descending M5 assessment under the session's isolation result. It retains the actual verified candidate, fresh evaluation and projection together. `aegis/replay_plan.py` checks the unique complete mapping against source and assessment inventory, including UUID, schema and snapshot identity, and checks the exact evaluated references. Source, recovery, scenario, proof frontier, input fences, capture, advisory cut, candidate outcomes and projection must agree. The sealed source and fresh physical validation still govern. Failure text for unavailable earlier evaluations may vary, while their version, pins and verdict must agree.

Load reconstructs the executable plan. Recording a starting report compares the entire anchor with a fresh load. Execution reloads the plan and uses fresh rows and schemas. Full-prefix post-repair verification uses the restricted reader. Report identity, starting and target cuts, evidence, release status, scope, exact pins, rows and projection are checked again before approval, checked reads and rollback. The reproduced edit now fails at `selected_cut`. A legitimate anchor remained active at 2 after refusal. Clean 4 declared as 2, a substituted tax pin, mixed evaluation, altered UUID/schema and rejected evaluation also fail. A valid repair still reached approved cut 4.

### C02 · Closed capture

The old offline path checked offsets but omitted baseline rows delivered at or after the fence. The Java writer retains a map of rows by slot and refuses both conflicts and new slots. `aegis/history_coverage.py` now validates source, topic, table, row key and stable identity before scoping. `aegis/m3.py` processes relevant pre-fence membership first. Subsequent deliveries may match a canonical original but cannot add a slot or fill a pre-fence gap. The shared check still validates positions, checkpoint offsets, independent revision coverage and unresolved channels. Unscopable identity or missing checkpoint proof prevents verification. A reliably scoped later sequence does not poison an earlier cut.

| Input | Before | After |
|---|---|---|
| M4 real pinned cut 4, repeated tax 303 at offset 4 | VERIFIED, exit 0 | VERIFIED, exit 0 |
| Same closed capture, repeat 304, no quarantine | VERIFIED, exit 0 | INVALID, exit 2 |
| New line slot after fence | Previously omitted by filter | INVALID, exit 2 |
| Restored cut 2 and M6 head, exact duplicate | Control | VERIFIED / EXECUTABLE |
| Restored input, one fils changed or new slot | Changed line certified in A07 | INVALID / REFUSED for both |
| Checkpoint behind relevant repeat | Boundary rule retained | UNVERIFIABLE / REFUSED |

The M4 mutation uses copied `m4-staged-final` storage and original read-only writer state and M2 proof. The M5/M6 perturbations use real restored pins and synthetic in-memory captures below the outer bundle seal. No claim is made that an edit bypassed an existing sealed checksum or that a live writer spontaneously lost a quarantine event.

### H01 · Checked manifest integrity

`aegis/replay_ledger.py` reads ID, body and previous ID in one SQL statement. Direct and active lookups use the same canonical decoder and digest check. Reports must also agree with their indexed plan, kind and creation time. `lab/m6_recovery.py` reconstructs a schema 2 manifest from the revalidated report and compares the complete canonical value before serving or rolling back. The schema carries the recovery run explicitly. The old cut-only corruption served 99. The same corruption on a valid cut-2 activation now raises an identity error. Even a recomputed digest cannot substitute another pin, scope, catalog, namespace or proof for the same report. The concurrent reader still sees the old complete pointer until commit. Rollback checks the previous pointer inside the transaction.

The guarantee covers the local SQLite read-manifest pointer. Iceberg table commits remain separate. `active` checks recorded identity only. Use `read-active` for current proof. Digests detect inconsistent or accidentally damaged local state. They cannot defend against coordinated replacement of every trusted record.

### M01 · Terminal search verdict

`aegis/history.py` and `aegis/recovery.py` previously allowed any invalid evaluation to dominate an unknown. The shared rule reports INVALID only for a nonempty set of conclusively invalid candidates. A mixed or empty set without a winner gives UNVERIFIABLE. A completed descending search can still select a verified fallback. Interruptions take precedence and clear the selection. `lab/m4b_stream.py` maps an interrupted M4 search to exit 3. The original A08 gave INVALID for invalid 4 and unproved 2. Both orderings now give UNVERIFIABLE.

### M02 · Expired transaction

The old helper reduced a line to a slot without checking its full token or amount against the fixed result. A01 returned RESOLVED after changing the token and adding one fils. `aegis/redrive.py` checks the withheld event against the original input, the entire buffered event map against the expired DLQ, and all ordered transaction slots against header, lines and tax. It checks source/run, revision, transaction XID and per-event LSN, begin/end, time, collection counts, keys, ordering and amounts. `lab/m6_redrive.py` collects both isolated deliveries before resolving. The helper validates topic-local positions, keys and values, the single output and M2 prefix. Proof includes the original, captured and retained input digests. Missing inputs and outstanding rejects block resolution.

A's `runs/m6-dr1/redrive-1a5a37fe216543b2b8831d7b5ecd5762/` contains the fresh 5-second expiration, original input, quarantine, captured redelivery, output and final negative probe. Sequence 2 was held, then resolved with the genuine line. A later one-fils conflict was quarantined as `late_or_reused_xid` and remained held. Exactly one logical revision was emitted. Original rejected inputs and dead letter were unchanged. This proof applies to that event set only.

### M03 · Warehouse permissions

The old restore verifier loaded catalog Admin plus S3 Write. A's `auth.log` showed that ordinary bucket Read/List alone could not open the catalog. The [SeaweedFS 4.59 permission implementation](https://github.com/seaweedfs/seaweedfs/blob/4.59/weed/s3api/s3tables/permissions.go) and the local trials in `auth2.log` identified the bucket-qualified catalog actions.

`lab/m4a_services.py` provisions a distinct verifier credential with bucket-scoped Read, List, GetTableBucket, ListNamespaces and GetTable, using the `s3tables:` prefix for the last three. Verification-only service configuration contains only the reader. `lab/m5_demo.py` ends preparation before assessment. M6 uses the restricted source, a separate replay warehouse and writer, and a restricted verification client even during replay. `lab/m7_history_comparison.py` also opens the restricted service. Report files and the SQLite ledger use local workspace access. No storage write grant is needed to emit them.

A's `priv1.log` and B's `permissions.log` confirm a pinned snapshot and Parquet read, S3 ACCESS_DENIED for append and deletion, REST Forbidden for namespace creation, unchanged contents, local report output and successful writer append. The permanent test uses only its own disposable namespace. Windows account separation, raw host filesystem isolation and defense against a local administrator are outside this lab.

### M04 · Hosted workflow

Authenticated GitHub job logs for [162244842494](https://github.com/saeed4mer/AEGIS/actions/runs/52447385076/job/162244842494) and [162244843350](https://github.com/saeed4mer/AEGIS/actions/runs/52447385591/job/162244843350) are summarized in A's `diagnosis-*.log`. Both ran 44 methods with one failure, one class setup error and five skips. The offline recovery and PostgreSQL class setup failures occurred in `initdb`. Its child `postgres.exe -V` returned no version and emitted “The current directory is invalid.” The subsequent missing-program message alone was misleading. The exact runner ACL was not observed.

`lab/aegis_postgres.py` now uses the resolved binary directory as the process working directory, keeping absolute private data, password and log paths. `.github/workflows/quality.yml` separates installation, checksum-gated PostgreSQL setup and executable checks, the unchanged probe, full discovery and artifact/configuration checks. It keeps nonzero exits fatal and retains only filtered diagnostics. B's `workflow.log` records local YAML and PowerShell parsing. The 15-minute hosted job still requires five explicit native skips. The owner must authorize a commit and push, then review a real hosted result. No remote changes were made.

### L01 · Retained measurements

`lab/m7_benchmark.py` formerly wrote the success path in a finally block on every scale. It now refuses a used path, publishes a fully completed file without replacement and retains failed or interrupted work under a unique failure name. `lab/m7_publish_benchmarks.py` refuses existing directories and failed input, staging the CSV and summary together before a Windows directory rename. Use fresh destinations per `README.md`, `docs/M7_BENCHMARKS.md` and `docs/M7_OPERATIONS.md`. No in-place replacement option was introduced.

B's `bounded/` used 1,000 invoices, one warm-up and one measured repetition per cell. Raw and published counts were 60. False accepts were 6/4/0 and wrong selections 8/6/0 for A/B/C. Policy C had no false rejects or unsupported selections. This is a correctness check. No new latency inference or 100,000-invoice run was made.

## Regression and native evidence

The new permanent discovery methods comprise four in `tests/test_m6.py` and eight in `tests/test_remediation.py`. They cover frozen membership and scope, checkpoint lag, mixed mappings, search ordering and interruption, active and prior manifest damage, same-report substitution with recomputed identities, PostgreSQL process launch, raw and published sentinels, interrupted scales and publication failures. Existing native M6 methods also exercise both cut edits, pin substitution, prior-pointer preservation, a correct redrive, altered transaction, amount, line, source, order and key, incomplete delivery and later conflict. `tests/native_permissions.py` is an additional explicitly invoked Windows service test. No native fixture was made optional to change a result.

| Check | Observations | Evidence |
|---|---|---|
| Initial integration pass | 66 passed in 408.660 s, zero failures, errors or skips. The extra complete-mapping test was added afterward | A `regression.log` |
| Final full discovery | 67 passed in 215.685 s, zero failures, errors or skips | B `regression.log` |
| Separate native permissions | 1 passed in 65.207 s, no failures, errors or skips | B `permissions.log` |
| Portable discovery | 62 passed, 5 skipped, no failures or errors in 129.841 s. Local workflow step exited 0 | B `portable.log` |
| Artifact and configuration step | 5 passed in 3.361 s, no failures, errors or skips. These repeat tests already counted in discovery | B `validation.log` |
| Probe and environment | 216 aggregate passes, 210 invoice failures, 999 mismatches, selected 5, zero incorrect choices, altered 7 fell back to 6, missing evidence refused. No broken dependencies | B `probe.log`, `pip.log` |
| Bounded correctness | 60 samples with successful publication | B `bounded-check.log`, `bounded/published/` |

On the fresh native lifecycle, interruption occurred after the sequence-3 header commit and before its ledger observation. The interrupted result was UNVERIFIABLE. Retry reconciled four writes and committed five. Repeat reconciled nine and committed zero. Both repairs verified four headers, nine lines and four taxes and the latest projection against the independent prefix. Approval moved 2 → 4 and rollback restored 2. The terminal deliberate extra append caused refusal with the earlier pointer preserved. This controlled callback tests the gap between a storage commit and ledger observation. Power loss was outside scope. The test warehouse ends with an intentional negative control. Never reuse it as healthy input.

A's `runs/m6-test-02d981b5a399/` and B's `runs/m6-test-34ac925d4903/` contain the ledgers and reports. `crosscheck-fix.py` independently recalculates the report and manifest digests, checks every activated pin against its report, compares the starting pins against the genuine cut-2 inventory, and checks bundle equality. `crosscheck-fix.log` and `monitor.prom` document the live HTTP scrape against the new schema. The active cut was 2 after rollback. The last verified cut and all three role metrics were 4. The measured gap to that verified cut was 0 and release held was 1. The exporter observes recorded history. It is not an approval service. Grafana provisioning and historical timing were not repeated.

B's `reopen.log` records a separate M5 verifier process using reader-only service credentials. It rejected cut 4 for missing rows and verified cut 2. B's `post.log` and `fence-post.log` repeat the independent challenges on the final source. The malformed selection and damaged manifest were refused. The three M4 CLI exits were 0, 2 and 2. The extra `runs/m5-reopen` copy kept this assessment separate from the full regression fixture.

## Compatibility, Git and limitations

- B's `provenance.log` confirms all 55 approved method names remain in discovery and lists the added methods, source equality checks and all eight tag targets. M0–M7 remain ordered ancestors. `main` stays at the original SHA with local changes unstaged. Only the owner can authorize the next commit and push.
- The historical audit, original probe and raw M7 file retained SHA-256 values `F5B8079E564CB2FD1952D2EB97C63B12517740A8F888C1702F754F6E5B5437AA`, `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3` and `F40DCEF1DB29012F41C569C135A2E3E6BCC847CAA7F93E85FCE777F274D2AF8E` respectively. All tracked benchmark and monitoring files matched the audit copy byte for byte.
- Existing M5 bundles were readable without rewriting their contents. New verifier credentials and service files are provisioned locally on a copied warehouse. Existing plan files must reconstruct exactly. Old manifests lack explicit recovery scope. They remain inspectable as historical records but cannot pass the new schema 2 checked-read and rollback path. Use a fresh workspace and explicit reapproval. Rechecking an old redrive needs the original transaction and captured worker inputs.
- The synthetic laptop lab shares a physical failure domain. Assumptions include a cooperative single writer, trusted retained proof and closed bounds, at-least-once delivery and local read-only publication. No business write release, distributed commit, dbt integration, host-loss protection or independent acceptance is claimed. Time-based RPO is unknown. The unsuccessful monitored repair remains in the historical evidence. The 100,000-invoice case is unmeasured.

## Recommended independent re-audit

Use a fresh short path on D: with the installed native runtime and all services stopped. The following PowerShell copies the source under review and private fixtures. Include the two new test files even before staging. For a fresh clone generate equivalent M5 and redrive fixtures per [operations](M7_OPERATIONS.md). The redrive must belong to the same source/run. Run the steps serially and inspect each exit before continuing.

```powershell
Set-Location D:\AEGIS
$root = (Get-Location).Path
$py = "$root\.venv\Scripts\python.exe"
$w = "$root\runs\review-$([guid]::NewGuid().ToString('N').Substring(0,6))"
New-Item -ItemType Directory $w,"$w\tmp","$w\.venv\lakehouse","$w\runs\m5-full-03"
git ls-files | ForEach-Object {
    $target = Join-Path $w $_
    New-Item -ItemType Directory -Force (Split-Path $target) | Out-Null
    Copy-Item -LiteralPath $_ -Destination $target
}
Copy-Item tests\test_remediation.py,tests\native_permissions.py "$w\tests"
Copy-Item .venv\lakehouse\seaweedfs-4.59 "$w\.venv\lakehouse" -Recurse
foreach ($item in 'bundles','recovery-warehouse','prepared.json','outage.json','recovery-run.json','observed.json') {
    Copy-Item "runs\m5-full-03\$item" "$w\runs\m5-full-03" -Recurse
}
$env:AEGIS_PG_BIN = "$root\.venv\pg-tools\pgsql\bin"
$env:TMP = $env:TEMP = "$w\tmp"
$env:AWS_EC2_METADATA_DISABLED = 'true'
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:AEGIS_M5_INTEGRATION_ROOT = "$w\runs\m5-full-03"
$env:AEGIS_M6_REDRIVE_ROOT = "$root\runs\fix01\runs\m6-dr1\redrive-1a5a37fe216543b2b8831d7b5ecd5762"
Set-Location $w
& $py -m pip check
& $py lab/iceberg_restore_probe.py
& $py -m unittest discover -s tests -v
& $py -m unittest discover -s tests -p native_permissions.py -v
& $py -m lab.m7_benchmark --config "$root\runs\fix02\bounded.json" --output bounded/results.json
& $py -m lab.m7_publish_benchmarks bounded/results.json bounded/published
```

For the isolated, destructive-to-test-data challenges only, first inspect the local scripts. Copy them into the fresh workspace above. `post.py` deliberately edits and restores the copied assessment and damages only its own new ledger. The standalone script below only changes its copied guard. Expect M4 exits 0, 2, 2 and no publishable target for either mutation.

```powershell
Copy-Item "$root\runs\fix01\post.py","$root\runs\fix01\crosscheck-fix.py" .
(Get-Content "$root\runs\fix01\check_fence.py" -Raw).Replace('D:\AEGIS\runs\fix01', $w) | Set-Content check_fence.py
& $py crosscheck-fix.py
& $py post.py
& $py check_fence.py
```

For another fresh redrive, copy the matching source transaction and installed Flink runtime. Keep the previous rejection and resolution directories intact.

```powershell
New-Item -ItemType Directory .venv\flink,runs\m5-full-03\source
Copy-Item "$root\.venv\flink\build","$root\.venv\flink\runtime" .venv\flink -Recurse
Copy-Item "$root\runs\m5-full-03\source\fixture.json" runs\m5-full-03\source
& $py -u -m lab.m6_redrive --m5-root runs/m5-full-03 --m5-run-id 20f4c272-f5c0-48d0-b4ad-df2e07461102 --workspace runs/m6-review --tools "$root\.venv\cdc-tools" --pg-bin $env:AEGIS_PG_BIN
```

For the portable job remove both integration root environment variables and run the workflow's discovery command. Verify that only the three saved M5 methods, one M6 replay method and one M6 redrive method skip. Review the hosted job after the owner's authorized push.
