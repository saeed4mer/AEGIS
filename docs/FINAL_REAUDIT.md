# Project AEGIS — final independent re-audit

29 December 2026 · Windows local lab · Business release **HELD**

## 1. Executive verdict

**PASS WITH LIMITATIONS.** Both original critical counterexamples now fail closed. Changing the selected cut in the partial assessment no longer lets the operator turn cut-2 proof into a cut-4 read. The standalone history verifier also rejects the contradictory tax redelivery that previously passed. The repaired system supports a credible local demonstration of evidence-based recovery, controlled replay and explicit read-only approval.

The conclusion applies to the declared candidate set and preserved proof, a trusted source and controlled local writer. It does not authorize business writes. No new blocking defect was demonstrated in the changed paths.

## 2. Exact audited commit and scope

- Audited `main` at **`5d25ff430ae9b541d20d9a1f3d5b9792fb228b34`**, also local `origin/main` and the head SHA of the successful hosted run in §8. The initial worktree was clean.
- The original `m7-complete` commit `2759a0122d44d3c16bfd32499d3da62250ca62ca` precedes remediation `4d6c8b1` and the final runner-account correction `5d25ff4`. I reviewed the 25-path delta, including tests, workflow and documentation. PostgreSQL business SQL, the independent exporter and store, the physical replay algorithm, Java jobs, monitor and historical benchmark directory have no implementation changes in that delta.
- I compared [the original audit](FINAL_TECHNICAL_AUDIT.md) and [remediation report](AUDIT_REMEDIATION.md) with `runs/final-audit/{challenge,fence}.log`, the original fence harness, `runs/fix01/baseline.log`, the retained redrive, and `runs/fix02/` post-fix, fence, regression and permission evidence. I treated those runs as historical controls.
- **W** below is `D:\AEGIS\runs\reaudit`. I copied tracked files there with SHA-256 equality checks, reused the installed interpreter and native tools and copied storage before reopening it. All new scripts, local logs, service credentials and disposable faults are confined to ignored W. Keep it private. Only this report is new outside ignored paths. No commit, tag, push, implementation or benchmark changes.

## 3. Original versus revised score

**72 → 93 out of 100.** The increase reflects successful negative controls at the original failure boundaries, preserved positive behavior, a real read/write permission distinction and hosted execution. The test count alone earns no credit. The score is a reviewer assessment, not an estimated probability of safe recovery.

## 4. Eight-finding closure matrix

References use lines at the audited SHA. Evidence names are relative to W unless stated otherwise. Confidence is high for the exercised cases. The job total has the evidence qualification in §8.

| ID | Original severity | Status | Decisive evidence and implementation |
|---|---|---|---|
| C01 | Critical | CLOSED | `review.log` and `suite.log`. `lab/m6_recovery.py:76–150,160–181,196–248`, `aegis/replay_plan.py:75–109`. The winning candidate, evaluation and projection travel together. Reload, record and approval compare against a fresh search. |
| C02 | Critical | CLOSED | `fence.log`, `fence/report1.json`, `review.log`. `aegis/history_coverage.py:13–42,100–142`, `aegis/m3.py:18–60`, `aegis/history.py:236–255`, `aegis/replay_plan.py:116–136`. Frozen baseline membership and repeat comparison apply across verification and planning. |
| H01 | High | CLOSED | `review.log`, `ledger.log`. `aegis/replay_ledger.py:77–137`, `lab/m6_recovery.py:196–267`. Atomic ID/body lookup and canonical digest validation, followed by full manifest reconstruction from revalidated proof. |
| M01 | Medium | CLOSED | `suite.log` and native mixed control in `review.log`. `aegis/history.py:179–217`, `aegis/recovery.py:198–221`, `lab/m4b_stream.py:298–302`. Inconclusive evidence takes precedence over partial invalidity. |
| M02 | Medium | CLOSED | `review.log`, `tests/test_m6.py:357–395`. `aegis/redrive.py:28–133`, `lab/m6_redrive.py:86–116`. Verifies transaction contents, both captured deliveries, unique output, original expired state and outbox prefix. |
| M03 | Medium | CLOSED | `perms.log` and native replay. `lab/m4a_services.py:76–91,170–201`, `lab/m5_demo.py:215–220,355–361,387`, `lab/m6_recovery.py:50–67,155–159`, `lab/m7_history_comparison.py:85`. Restricted verifier credential and separate writer passed real service controls. |
| M04 | Medium | CLOSED | `hosted.json`, `controls.log`, §8. `lab/aegis_postgres.py:24–52`, `.github/workflows/quality.yml:7–78`. The hosted gate passed on this SHA with the expected skip assertion. |
| L01 | Low | CLOSED | `controls.log`, `suite.log`. `lab/m7_benchmark.py:278–296`, `lab/m7_publish_benchmarks.py:12–44`, `aegis/m2/exporter.py:40–69`, `docs/M7_BENCHMARKS.md:22–32`. Exclusive publication, independent failure records and fresh destinations. |

## 5. Independent adversarial reproduction results

### C01 and H01 — candidate to checked read

The independent harness `review.py` uses a second disposable copy, `runs/m5-check`, and a new `runs/m6-check` ledger under W. The oracle is the known partial restore. Its tax table ends at 2, so it cannot establish four complete revisions. I saved a valid starting report, approved 2 and confirmed a checked read before applying faults.

- **On-disk mismatch.** I changed only the logical field `selected_cut` to 4, preserving the nested selection of 2. Planning and approval refused the changed assessment. The prior pointer stayed intact. Separate mutations to the nested version, inventory UUID and candidate snapshot history also failed. The harness restored the assessment bytes in a finally block.
- **Substituted proof.** Pairing the rejected candidate with the older evaluation failed validation. Replacing the anchor's tax pin with the rejected candidate's pin failed at record creation. Only the valid report existed. The fresh winner now determines the rows, cut, pins and projection. A saved scalar cannot choose another table set. The suite also tests the reverse cut substitution and changed plan bytes.
- **Manifest damage.** Against the healthy ledger I changed the body to cut 99 under the old ID. The checked read refused it. For stronger tests I recomputed the ID and injected a different tax snapshot, header UUID, unrelated report ID or legacy schema. Each was refused. A self-consistent but substituted previous target also failed rollback. Each injection was inside a disposable SQL transaction that was rolled back. The healthy read worked afterward. The suite separately covers direct ID corruption and old/new visibility through two SQLite connections.
- **Compatibility.** Schema 2 includes recovery-run identity. A legacy body with no such identity cannot equal a freshly derived manifest. The supported migration is a fresh workspace, verification and explicit reapproval, as documented at `docs/M7_OPERATIONS.md:26`. Raw pointer metadata, including the `active` command, is not checked read authorization. Use `read-active`. The ledger primitive is internal to the controlled writer model. Manifest hashes detect damage relative to trusted state and do not authenticate a hostile host.

### C02 and M01 — exact history and search

I reran the original standalone M4 script with only its workspace guard relocated. It copies the genuine staged warehouse, uses the original writer state, M2 proof and candidate 4 and invokes `lab.m4b_stream verify` against local SeaweedFS. No new Kafka records were manufactured on a running broker. I perturbed the retained capture in W. The baseline fence is 4 and the exclusive end and group checkpoint are both 5.

| Input | Expected | Observed |
|---|---|---|
| Original tax 303 at offsets 0 and 4 | Accept exact repeat | Exit 0, VERIFIED 4, HELD |
| Only offset 4 changes to 304 | Refuse conflicting repeat | Exit 2, INVALID, no cut, HELD |
| Exact copied baseline line, M5 cut 2 and M6 head 4 | Allow both | VERIFIED / EXECUTABLE |
| One-fils line conflict without quarantine | Block both | INVALID / REFUSED |
| Previously unseen line 99 after freeze | Block both | INVALID / REFUSED |
| Relevant repeat outside checkpoint coverage | Proof insufficient | UNVERIFIABLE / REFUSED |
| Conflicting live revision above 2 but inside head 4 | Preserve older prefix, block replay to 4 | VERIFIED / REFUSED |

The M5/M6 controls call the real restored evaluator and plan builder with synthetic capture variants, isolating the shared rule below the sealed-file checksum. They do not imply that a modified sealed capture passed the outer checksum gate. `tests/test_m6.py:111–140` also exercises a missing frozen slot, a baseline conflict above an earlier cut and uncertain identity.

The native mixed test paired known-invalid 4 with unreadable 2. It returned UNVERIFIABLE. `tests/test_remediation.py:22–49` drives both search implementations with controlled outcomes. Empty and mixed in either order return UNVERIFIABLE, all-invalid returns INVALID, a verified older fallback selects 2 and interruption returns SEARCH_INCOMPLETE. These are aggregation tests with substituted candidate results. They supplement actual storage checks.

### M02 and L01 — proof and output controls

I recomputed the retained redrive proof against the independent M2 store. It exactly matched the stored resolution. With the legitimate output fixed, I changed the replacement transaction ID, source name, net, line and slot, including corresponding changes to the purported original input. The helper refused each. Truncating the captured delivery or supplying the subsequent conflict also failed. The retained negative probe records `late_or_reused_xid` and HELD. The helper expects this particular two-delivery drill. It cannot clear arbitrary DLQ entries.

`controls.py` attempted a benchmark over an existing raw file, published a copy of the prior small run to a new directory, then attempted publication again. Both overwrite attempts exited 2 and bytes stayed identical. A deliberate invalid scale exited 1, generated an isolated failed record and left no successful output. Publishing it exited 2. `tests/test_remediation.py:105–145` covers interruption on the second scale and failed CSV staging. A sibling staged directory is renamed only after both files are built. The supported Windows rename semantics matter. `git diff --exit-code m7-complete -- benchmarks` was clean. No historical timing was repeated.

## 6. Complete regression results

Local times on 29 December 2026, UTC+04. See `times.log`, `probe.log`, `suite.log` and `perms.log`.

| Run | Start–end | Result |
|---|---|---|
| Preserved probe | 18:24:16–18:24:28 | Exit 0 |
| Full discovery with both roots enabled | 18:24:28–18:29:06 | **67 passed, 0 failures, 0 errors, 0 skipped**, 273.360 s reported by unittest |
| Separate native permissions method | 18:29:06–18:29:45 | 1 passed, 0 failures, 0 skips, 37.737 s |

`Get-FileHash lab/iceberg_restore_probe.py -Algorithm SHA256` matched **`7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`**. All 216 constructed combinations balanced globally and 210 failed invoice reconciliation. V6/V5/V6 preserved AED 1,050,525.00 with 999 mismatches and selected V5. Zero incorrect choices. Balanced alteration of batch 7 fell back to 6. Missing source evidence refused certification.

### Reproduction

From the audited checkout create a new ignored workspace with the same relative source tree. I copied every `git ls-files` path and verified matching hashes, copied `.venv/lakehouse/seaweedfs-4.59` to the same relative path, created `tmp` and copied `bundles`, `recovery-warehouse`, `prepared.json`, `outage.json`, `recovery-run.json` and `observed.json` from `runs/m5-full-03` under the same relative path. This respects direct-child guards and avoids restarting storage in an approved fixture. Use fresh destinations for repetition. These commands show the actual audit paths.

```powershell
$w = 'D:\AEGIS\runs\reaudit'
$py = 'D:\AEGIS\.venv\Scripts\python.exe'
$env:TMP = $env:TEMP = "$w\tmp"
$env:AEGIS_PG_BIN = 'D:\AEGIS\.venv\pg-tools\pgsql\bin'
$env:AEGIS_M5_INTEGRATION_ROOT = "$w\runs\m5-full-03"
$env:AEGIS_M6_REDRIVE_ROOT = 'D:\AEGIS\runs\fix01\runs\m6-dr1\redrive-1a5a37fe216543b2b8831d7b5ecd5762'
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:AWS_EC2_METADATA_DISABLED = 'true'
Set-Location $w
& $py lab/iceberg_restore_probe.py
& $py -m unittest discover -s tests -v
& $py -m unittest discover -s tests -p native_permissions.py -v
```

The additional scripts in W are local audit evidence, excluded from source control. With the same interpreter the commands were `& $py controls.py`, `& $py ledger_check.py`, `& $py -u fence.py` and `& $py -u review.py`. The fence run ended at 18:30:09 and the independent review at 18:30:45, both with exit 0. The last two scripts deliberately require a disposable audit path. They create new directories and are single-run controls. Do not point them at approved evidence for writing.

## 7. Native integration and permission validation

**Fresh execution.** The full suite started real temporary PostgreSQL clusters, performed Iceberg reads and writes, and exercised the local SeaweedFS catalog, S3 service and SQLite publication ledger. The separate native permission test in `tests/native_permissions.py:14–56` used `W/runs/permissions-5a35fd2b93bc493d8e51b1db287b5780`. Its reader scanned the pinned row and read Parquet magic bytes. An append and object deletion returned ACCESS_DENIED, catalog namespace creation returned Forbidden, and the original namespace, snapshot and row remained unchanged. Local report output succeeded. A separately authorized writer appended 11 to the original 9. This is a service permission test. The verifier and launcher still share a host account.

**Interruption and recovery.** In `W/runs/m6-test-12999369a081`, the callback after the sequence-3 header commit left only WRITE_INTENT in the ledger for that sequence. The native test inspected physical headers through 3 and lines/tax through 2. Retry reconciled four writes and made five commits. A repeat reconciled nine writes with zero new commits. Pins, logical history and checked invoice projection matched across both successful attempts. Four headers, nine lines and four taxes covered four revisions and three current invoices. Stale reports, an empty operator and an unexpected append were rejected. The final uncertain attempt was intentional. See `tests/test_m6.py:221–354`.

I independently queried SQLite read-only and recomputed report and manifest IDs without using application digest helpers. Every activated table, schema, UUID and snapshot matched its report. Starting pins also matched the original cut-2 inventory. Activation history was **approve 2 → approve 4 → rollback 2**. The original bundle bytes still matched the regression copy. The pointer transaction provides a consistent metadata switch within the controlled writer model. This drill injects a callback interruption, not arbitrary process or disk failure.

**Monitoring.** A new HTTP scrape from the actual exporter over loopback against that schema-2 ledger returned source 4, verified 4, active 2, all table cuts 4, gap to verified 0, pending availability 0 and business release held 1. After rollback the active target deliberately trails by two. See `ledger.log` and `scrape.prom`. The monitor reads recorded state. A successful scrape cannot authorize publication or independently attest to a manifest. The dashboard and benchmark configuration tests ran. No new full Grafana/Prometheus provisioning run was necessary for this unchanged collector interface.

**Retained inputs.** Three M5 methods inspect saved assessments. The M6 redrive method consumes the remediation Kafka/Flink artifacts and recomputes proof with M2 evidence. The standalone M4 check reopened a copy of the staged native warehouse. I did not regenerate the complete upstream stream, crash drill or original 13-scenario restore. These results support the specific redrive and retained data paths only.

## 8. Successful hosted CI evidence

The public GitHub API returned **success** for [workflow run 52539074055, job 162551851603](https://github.com/saeed4mer/AEGIS/actions/runs/52539074055/job/162551851603), push to main, attempt 1, 14:15:29–14:17:18 UTC. The exact SHA matches §2. Checkout, Python setup, dependency installation, PostgreSQL setup, original probe, portable regression and M7 artifact/configuration validation all succeeded. The failure-only diagnostic upload was skipped. Public metadata is retained in `hosted.json`.

The public job metadata was available, but the request for detailed logs returned HTTP 403. **Exactly five skips are enforced by the successful step** at `.github/workflows/quality.yml:53–66`. It checks the unittest exit status and the exact success summary. The portable count of **62 passed and 5 skipped** is inferred from this gate and independent discovery at that SHA, with no direct hosted log count available. With the roots absent, `controls.log` identifies three M5 artifact methods, one native replay and one redrive method. An AST comparison confirmed that every original test method remains. The job does not pin the total method count. The extra validation step runs `test_m7.py` and does not launch native monitoring. I found no failure suppression.

The PostgreSQL launcher runs from the binary directory with absolute cluster paths. On Windows it creates a new private cluster root, resolves the current account SID and grants inheritable Modify only to that SID on that directory and children. There is no Everyone, Users, drive-wide, database superuser or workflow write grant introduced by the correction. This review establishes the scope of the code and successful runtime behavior, without claiming inspection of the ephemeral runner's effective ACL. Workflow permissions remain contents-read. Diagnostics retain filtered identifiers and totals. No new committed credential material was found in the changes.

GitHub warned that checkout v4 and setup-python v5 target Node 20 and were forced onto Node 24. Both steps succeeded. This is a non-blocking action maintenance warning. The README and remediation document's pending hosted status describes the earlier review point and is superseded by the linked run.

## 9. New findings

No new actionable severity-rated defect was confirmed in the reviewed delta. Two operational observations matter. First, a future workflow could assert the intended suite size or IDs as well as the skip count. Second, the pending wording in the README should be refreshed when the owner next updates the project narrative. Neither changes the observed verification result. No implementation or documentation remediation was performed here.

## 10. Remaining limitations

The laboratory still shares a laptop, disk and user account. It assumes a trusted SQL writer, protected independent evidence, sealed inventory, honest closed-input boundaries, retained snapshot objects and a cooperative local writer. Checksums cannot defeat coordinated rewriting of trusted artifacts. Transport remains at least once. Replay requires retained inputs. Business writes remain HELD. There is no production failover, global cross-table commit, regulatory certification or dbt integration.

Original timings apply to the historical M7 code and prepared synthetic incident with scripted approval. The two successful repaired reads of 67.34 and 73.13 seconds and the failed multipart attempt remain historical observations. Human delay and time-based RPO are unknown. There is no 100,000-invoice measurement. I relied on the prior full raw-data recalculation and unchanged benchmark artifacts. The benchmark establishes neither a field error rate nor zero future false accepts.

## 11. Revised weighted technical assessment

| Category | Prior | Revised | Basis for remaining deductions |
|---|---:|---:|---|
| Architectural integrity | 13/15 | 14/15 | The separated reader is a substantial improvement. Multiple layers still represent candidate and report identity independently. |
| Data correctness and independent evidence | 18/25 | 24/25 | Both repeat and membership checks passed. The exact normalized input contract still spans Java and Python with limited cross-language variation tested. |
| Streaming and storage reliability | 11/15 | 14/15 | Strong retained restart and new permissions evidence. Coverage of the interval between output delivery and checkpoint completion remains limited. |
| Recovery, replay and publication safety | 10/20 | 19/20 | Both original unsafe paths failed closed. Controlled interruption leaves fewer failure modes exercised than a process kill during publication. |
| Testing and benchmark credibility | 9/10 | 9/10 | Raw results remain credible. Several scenario instances share the same mutation and some integration methods validate stored outputs. |
| Reproducibility and operations | 7/10 | 8/10 | Hosted execution now passes. Manual native fixture generation, fixed ports and installed Windows runtime layout still require careful orchestration. |
| Portfolio and interview defensibility | 4/5 | 5/5 | Specific problem, inspectable negative controls and credible remediation story. |
| **Total** | **72/100** | **93/100** | **All eight original findings closed within the stated scope.** |

## 12. Final portfolio verdict

**Yes.** AEGIS is technically defensible as a flagship junior data engineering project. No further mandatory engineering change was identified before presenting it as a bounded experimental lab. Lead with the aggregate counterexample and explain how independent source records expose a balanced mutation or a whole missing invoice. Show the failed approval counterexample, fresh selection binding, retry ledger and difference between a verified and an active target. These results substantiate the problem and distinguish the work from routine ingestion.

The strongest interview claims are exact historical checks within a declared inventory, independent evidence and offset coverage, scoped quarantine handling, physical retry reconciliation and explicit read-only activation. Explain why an older point can be valid while release stays held. Avoid claims of production readiness, uniqueness, enterprise scale, guaranteed newest global recovery, exactly-once transport, universal redrive, guaranteed zero loss or regulatory compliance.

**Implemented technologies** include Python, SQL/PLpgSQL, PostgreSQL, psycopg2, Java, Maven, Debezium, Kafka Connect, Kafka KRaft, confluent-kafka, Apache Flink, Apache Iceberg, PyIceberg, SeaweedFS REST/S3-compatible storage, Parquet, PyArrow, NumPy, SQLite, SQLAlchemy, unittest, PowerShell, GitHub Actions, Prometheus and Grafana. S3 compatibility here uses local service endpoints.

## 13. Evidence-backed resume bullets

- Built a local Iceberg recovery lab where all 216 synthetic restores passed aggregate checks and 210 contained invoice-level inconsistencies.
- Compared three verification policies across 1,800 measured runs at 1,000 and 10,000 invoices. Independent source evidence prevented acceptance of all six known-invalid cases at each scale.
- Tested interrupted Iceberg replay with a SQLite reconciliation ledger. Retry reused four committed writes, completed five and repeated with zero additional commits before read-only approval and rollback.

## 14. Final disposition

**PASS WITH LIMITATIONS.** The original critical defects are resolved in the tested model. No unresolved critical or high finding prevents acceptance. The business release remains **HELD**.

### Master-conversation handoff

> Re-audited main at `5d25ff430ae9b541d20d9a1f3d5b9792fb228b34`. PASS WITH LIMITATIONS, 93/100 versus 72/100. All eight findings CLOSED, no new mandatory work. Full local suite 67 passed, zero failures or skips, plus one native permission pass. Original probe reproduced 216/210. Fresh M4 conflict, M6 selection, schema-2 integrity, retry, approval, rollback and monitoring controls passed. Redrive used retained Kafka/Flink inputs. Hosted run 52539074055 succeeded on the same SHA with five enforced skips. The action runtime warning is non-blocking. Suitable as a flagship experimental portfolio lab. Business release HELD. Report at `D:\AEGIS\docs\FINAL_REAUDIT.md`. No implementation, benchmark or Git history changes.
