# AEGIS independent technical audit

29 December 2026 · Windows local laboratory · M0–M7 · Audit only

## 1. Executive verdict

**FAIL — REMEDIATION REQUIRED** · **72/100** · **2 critical, 1 high, 4 medium, 1 low**

**Yes, an operator can approve the wrong recovery point.** In an isolated copy of the partial restore, M5 rejected cut 4 because tax revisions 3 and 4 were absent. Changing one unsealed number in its report from 2 to 4 was enough for M6 to generate an executable plan, record a verified starting report and activate all three rejected pins. The checked reader reported cut 4 while returning the cut-2 projection. No source edits, rewritten audit evidence, forged digests, competing writers or direct database changes were needed for this result.

A second failure occurs earlier. The standalone M4 verifier certified a closed capture with two different amounts for the same baseline tax row. It ignored the conflicting redelivery after the baseline boundary. The stored financial rows still matched the audit. The false claim was that the input was free of relevant conflicts.

Neither test released business writes. Both violate mandatory gates. Suspend reliance on automated certification and manifest approval pending the tests in §16. The invoice experiment, most physical verification checks and the tested replay retry remain credible.

## 2. Exact audited commit hash and Git state

- Repository `D:\AEGIS`, branch `main`, HEAD **`2759a0122d44d3c16bfd32499d3da62250ca62ca`**. Local `origin/main` and peeled `m7-complete` agreed. No fetch or ref update. Hosted workflow records independently name this SHA.
- Initial `git status --short --branch` showed only `## main...origin/main`. There were 108 tracked files and 26 commits on both the full and first-parent walks. Each tag was verified as an ancestor of its successor with `git merge-base --is-ancestor`. M0 through M7 peel to `2b9b2e3`, `2844f41`, `e625ac8`, `9e8327c`, `929b84c`, `b238f9d`, `f259470`, `2759a01`. Full IDs are in `hygiene.log`.
- The only new file outside ignored output is this uncommitted report. No implementation, approved fixture, tracked test, benchmark, tag or commit was changed.

## 3. Scope and methodology

I reviewed `AGENTS.md`, README, specification, status and handoff, the locally extracted V1 guide (`.venv/guide.txt`), M0–M7 completion documents, M2 architecture, M3A/M4A checkpoints, M7 architecture, ADRs, benchmark, demo and operations notes against source, tests, dependencies, workflow, retained outputs and fresh runs. The guide was available as local text. I did not authenticate the provenance of a separate PDF. Technical conclusions use executable behavior over milestone summaries.

Work included a baseline and trust review, isolated regression, challenges to evidence and publication, independent recalculation and a bounded rerun, native follow-up and grading. Distributed runs were serialized. All new fixtures, scripts and logs are under **`D:\AEGIS\runs\final-audit`**, called **W** below. Relative audit log names resolve there. Source references resolve at the audited repository root. Times use local Windows UTC+04 on 29 December. Elapsed times come from individual runs, excluding the gap between audit sessions.

### Milestone coverage

| Milestone | Implemented scope | Independently inspected | Independently executed | Findings | Verdict |
|---|---|---|---|---|---|
| M0 | Real local snapshots and visibility permutations | Probe, hash, test assertions | Probe and tests | None | Reproduced |
| M1 | Exact replacement views and search | Planner, SQL, evidence, reader | Real Iceberg regressions and small comparison | None in declared model | Supported |
| M2 | PostgreSQL outbox and offline recovery | SQL, grants, writer, exporter, store | Fresh clusters, role tests, outage and refusal cases | Trusted writer | Supported locally |
| M3 | CDC and keyed assembly | Connector, both event paths, checkpoint records | Fresh pgoutput, Connect, broker and assembly | Restart evidence retained | Bounded |
| M4 | History ingestion, pins, capture, comparison | Java writer, Python verifier, maintenance evidence | Fresh Flink history commits and cut 3, standalone CLI on copied native store | C02, M01 | Unsafe conflict gate |
| M5 | Logical restore and candidate search | Fixture generation, isolation and all 13 saved scenarios | Reopened copy, fresh candidate reads and faults. No new full restore generation | M01, M03 | Partial |
| M6 | Plan, replay, redrive, activation | Writer, ledger, CLI, DLQ inputs and outputs | Fresh interruption/retry, approval, rollback and failure injections. Retained Flink redrive | C01, H01, M02 | Unsafe activation |
| M7 | Measurement, monitoring and CI | Raw data, harness, workflow, stack, runbooks | Recalculation, 60-sample check, Fresh exporter, Prometheus, Grafana and monitored recovery | M04, L01 | Mixed |

## 4. Actual architecture reconstructed from source

The Java paths below use **F** for `flink/src/main/java/aegis` and **J** for `lakehouse/stream/src/main/java/aegis/history`. “Fresh” means executed during this audit. “Retained” identifies evidence whose producer was not rerun for that particular result.

| Component and entry | State owner and communication | Evidence |
|---|---|---|
| 1. PostgreSQL, `lab/aegis_postgres.py`, `aegis/m2/source.py:52–76` | Local cluster, psycopg2, source singleton, run counter, invoice_header, invoice_line, invoice_tax | Fresh |
| 2. Outbox, `aegis/m2/schema.sql:44–122` | Same SQL transaction writes audit.outbox and business revision. Restricted function and grants | Fresh |
| 3. Auditor, `aegis/m2/exporter.py:40–105`, `store.py:119–187` | Read-only repeatable-read SQL to canonical JSONL and manifest files, independently reopened by Python | Fresh |
| 4. Debezium, `lab/aegis_cdc.py:57–86,121–170` | PostgreSQL publication, logical slot and WAL to Connect via pgoutput. Initial snapshot plus inserts | Fresh continuous run |
| 5. Kafka, same file lines 99–118,171–222 and `lab/KafkaLabProcess.java` | One KRaft broker/controller, source-prefixed three business topics and transaction topic. Connect stores offsets/config/status | Fresh continuous run |
| 6. Flink, F/`RevisionJob.java:117–154`, `Assemble.java:43–187`, `Contract.java` | KafkaSource, prefix-keyed maps, processing timers, filesystem checkpoints, Kafka baseline and revision envelopes | Fresh continuous run. Crash retained |
| 7. DLQ and quarantine, F/`Assemble.java`, J/`HistoryAssembly.java`, `lab/m6_redrive.py:47–127` | Separate Kafka rejection channels, scoped evidence files, isolated reassembly on separate broker | Retained native events, fresh resolution function |
| 8. Flink Iceberg writer, J/`HistoryJob.java:90–174`, `HistoryAssembly.java:50–190`, `RevisionInput.java`, `HistoryCatalog.java` | Run-keyed ordered revisions branch into three append sinks. REST catalog and S3 objects | Fresh continuous run, retained fault and maintenance |
| 9. Primary store, `lab/m4a_services.py:20–48,76–100,151–192`, `lab/m4b_continuous.py` | Native SeaweedFS, REST 18181 and S3 18333. Iceberg v2 metadata, Avro manifests and Parquet | Fresh service and copied native history |
| 10. Restore, `lab/m5_demo.py:94–160,173–238,281–365`, `lab/m5_faults.py:22–85` | New bucket, UUIDs, namespaces and object mappings. Separate directory and process on 22181/22333 | Retained creation, fresh reopening |
| 11. Candidate verifier, `aegis/recovery.py:91–158,198–266`, `history.py:100–251` | Validates restored mapping, compares rows and independent evidence, emits assessment JSON | Fresh |
| 12. Retained input, `lab/m4b_stream.py:154–223`, `aegis/history_coverage.py:51–121` | Kafka consumer freezes offsets, keys, values, group fences, DLQ and quarantine to capture.json | Retained M5 capture, fresh checks |
| 13. Planner, `lab/m6_recovery.py:75–130`, `aegis/replay_plan.py:49–122` | Combines assessment, inventory, audit frontier and retained revisions into immutable plan file | Fresh |
| 14. Repair, `aegis/replay.py:40–174` | PyIceberg writes separate plan namespace on 26181/26333. Base from restored rows, later units from capture | Fresh |
| 15. Ledger, `aegis/replay_ledger.py:17–140` | Local SQLite attempts, observations, reports, manifests, activations and singleton pointer | Fresh |
| 16. Recheck, `aegis/replay.py:142–174` | Reopens tables, reconciles writer provenance, calls M4 evaluation against M2 and capture | Fresh. Shared verification code |
| 17. Operator, `lab/m6_recovery.py:162–204,223–272` | CLI approval and rollback call ledger activation with operator text and report identity | Fresh, scripted approval |
| 18. Reader, same file lines 206–213 and 244–269 | Whole manifest via SQLite join, checked projection via report revalidation. No billing or write endpoint | Fresh |
| 19. Monitoring, `lab/m7_monitor.py:40–196`, `lab/m7_monitor_stack.py:72–154`, `monitoring/` | File and read-only SQLite observations over HTTP to Prometheus and provisioned Grafana | Fresh exporter, Prometheus, Grafana and monitored recovery |

## 5. Comparison against the original project requirements

- **Approved substitutions.** Guide pp. 5–6, 14 and the milestone records allow a local learning lab. The available Python 3.13.7, pip/venv, unittest and PyArrow 25.0.0 replace the example environment. The probe pins the Arrow version. Native PostgreSQL and SeaweedFS REST/S3 replace the unavailable Compose deployment and alternative catalog. Real cross-client Iceberg access is preserved. The split into two Java jobs adds a durable inspection and replay boundary. Python/SQLite implements reconciliation. There is no dbt integration.
- **Different interface and failure model.** The proposed unified CLI became separate `aegis` and `lab.*` modules. M5 copies records into new tables with provenance. This is the guide's logical restore option, with neither metadata disaster reconstruction nor physical failover. M6's two-transaction gap is a scaled example. Approval is explicitly simulated.
- **Resource-driven scope.** Single-partition inputs, single local writers, staged service lifetimes, small recovery history, offline monitoring and omitted 100k measurement constrain claims. They do not invalidate the bounded experiments.
- **Unmet or partial.** Guide pp. 15–18 require read-only verifier access, correct uncertainty precedence, no unresolved conflicting input, and publication of exactly the verified bundle. See C01, C02, M01 and M03. The proposed CI distributed smoke is manual. Offline metrics cannot supply live pending counts or a continuous writer timestamp. The guide's inventory-to-persisted-verdict timer is wider than M7's in-process comparison.

## 6. Original probe reproduction results

`Get-FileHash lab/iceberg_restore_probe.py -Algorithm SHA256` returned **`7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`**, equal to the supplied baseline. One historical change introduces this path. `.gitattributes` preserves bytes. Standalone output in `probe.log` and the two M0 regression methods agree.

All 216 synthetic visibility combinations passed aggregate checks. **210** failed per invoice. V6/V5/V6 retained **AED 1,050,525.00**, mismatched **999/1,000**, and selected V5. Zero choices disagreed with the latest known good common batch. Coordinated batch 7 balanced internally but fell back to 6. Absent proof prevented certification. The test wraps real snapshot reads and checks files while the temporary warehouse is open. The distribution describes this permutation fixture only.

## 7. Full regression and integration-test results

The direct-child path guards in `lab/m5_faults.py:22–41` and `lab/m6_recovery.py:30–42` and the random sibling created at `tests/test_m6.py:163–168` matter. Running against the original root would reopen its service and append to its logs. I copied the 108 tracked files to W with SHA-256 equality checks, copied the installed SeaweedFS runtime and copied the needed M5 data. The interpreter, PostgreSQL tools and read-only redrive inputs were reused by absolute path. No test source was changed.

For a fresh reproduction use an unused directory for W and keep it under ignored `runs`. The following shows the setup with the actual paths. Do not copy over this audit's output. The local audit scripts in W are intentionally untracked and use that path as a fault-containment check.

```powershell
Set-Location D:\AEGIS
$W = 'D:\AEGIS\runs\final-audit'
$py = 'D:\AEGIS\.venv\Scripts\python.exe'
$env:AEGIS_PG_BIN = 'D:\AEGIS\.venv\pg-tools\pgsql\bin'
$env:AEGIS_M6_REDRIVE_ROOT = 'D:\AEGIS\runs\m6-native-01\redrive-25d034c5e260494280a2dc7a94a39a84'
# Initial setup only, in a new W
New-Item -ItemType Directory "$W/tmp","$W/.venv/lakehouse","$W/runs/m5-full-03" -Force
git ls-files | ForEach-Object {
    $target = Join-Path $W $_
    New-Item -ItemType Directory -Force (Split-Path $target) | Out-Null
    Copy-Item -LiteralPath $_ -Destination $target
    if ((Get-FileHash $_).Hash -ne (Get-FileHash $target).Hash) { throw $_ }
}
Copy-Item .venv/lakehouse/seaweedfs-4.59 "$W/.venv/lakehouse" -Recurse
foreach ($part in 'bundles','recovery-warehouse','prepared.json','outage.json','recovery-run.json','observed.json') {
    Copy-Item "runs/m5-full-03/$part" "$W/runs/m5-full-03" -Recurse
}
Set-Location $W
$env:TMP = $env:TEMP = "$W\tmp"
$env:AEGIS_M5_INTEGRATION_ROOT = "$W\runs\m5-full-03"
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:AWS_EC2_METADATA_DISABLED = 'true'
& $py -m pip check
& $py lab/iceberg_restore_probe.py
& $py -m unittest discover -s tests -v
```

| Execution | Start – end | Observed result |
|---|---|---|
| pip check and standalone probe | 08:28:35–08:28:47 | No broken requirements. All five expected lines |
| First discovery, `regression.log` | 08:28:47–08:32:58 | 55 run in 247.156 s, 54 passed, 0 assertion failures, 1 error, 0 skipped |
| M5 recheck, `m5-recheck.log` | 08:33:15–08:33:18 | 11/11 passed after adding the omitted file |
| Full repeat, `regression-final.log` | 12:09:52–12:25:18 | 55 discovered and passed in 917.012 s, 0 failures, 0 errors, 0 skipped |
| Adversarial script, `challenge.log` | 08:32:58–08:33:30 | 11 probes, including failures of safety properties |
| Bounded comparison, `small-result.json` | 08:33:30–08:33:39 | 60 rows, policy counts matched |
| Continuous pipeline | 08:33:39–08:35:52 and 12:25:24–12:28:32 | First blocked by Flink sandbox check. Ordinary Windows retry exited 0, verified 3, held |
| M4 CLI check, `fence.log` | 12:05:47–12:06:29 | Both invocations returned 0, including the conflicting input |
| Monitored recovery | 12:06:29–12:09:52 | Passed. Validation and new repair evidence in W |

Windows wall-clock readings jumped during this audit, including a long gap between successive replay reports on the full repeat. Timings describe observed runs on this machine. No performance inference uses the repeat suite duration.

The first discovery error was mine. I initially omitted `observed.json` from the copied M5 fixture, required at `tests/test_m5.py:192`. I supplied the original file by copy and ran `& $py -m unittest discover -s tests -p test_m5.py -v`, then repeated discovery. The GitHub workflow does not enable this fixture. This local error cannot explain its failures.

**What the suite establishes**

- The 50 portable methods include real temporary PyIceberg/SQLite/Parquet work and native PostgreSQL, plus local fixture tests. `tests/test_m2.py:64–264` checks privileges, concurrent visibility, rollback, IDs, interrupted exports, range damage and pin binding. The offline test starts another cluster and launches recovery against stopped-source artifacts. M1 exercises gaps, shuffled records, invalid keys, unavailable objects and budget exhaustion. M0's read spy wraps the real function.
- Three `NativeRecoveryTests` at `tests/test_m5.py:146–222` consume saved assessments, mappings and outage observations. The scenario table checks clean 4, eight fallbacks to 2, three refusals and one incomplete search. No new 13-scenario production run occurred. The timeout test substitutes a process failure. The test at `tests/test_m6.py:259–274` reads retained native redrive JSON and recomputes selected digests. It does not start a broker.
- `tests/test_m6.py:163–254` starts real storage, writes Iceberg tables and a SQLite ledger, injects an exception **after** the header commit, reopens, retries, reruns, exercises stale/unverified/blank approval refusals, publishes, rolls back and introduces an unexpected append. See `W/runs/m6-test-c4370d4593fb/` and `W/runs/m6-test-7004e8dd316b/`. The interruption is a controlled callback with cleanup, distinct from process death or loss of power.
- M7 uses a 24-invoice warehouse, actual HTTP endpoint, configuration checks and assertions on stored outputs. The fixture shares production helpers and benchmark oracle definitions. Independent recomputation and negative controls below address these dependencies.

## 8. Independent adversarial test results

Commands from W were `& $py -u challenge.py` and `& $py -u fence.py`, each on fresh output paths. See `challenge.log`, `fence.log`, `fence/capture{0,1}.json`, `fence/report{0,1}.json`, `runs/m5-challenge/`, `runs/m6-challenge/` and `runs/m6-loss/` under W. The scripts are local audit material. The expected answers below follow from explicit missing keys, invoice counts, input identity and the guide, independent of the functions producing verdicts.

| Check and independent expectation | Construction and execution | Actual result |
|---|---|---|
| A01. Only the original missing line can close the expired transaction | Local `verify_resolution` on retained quarantine, resolution, fault input and M2 proof. Keep output fixed, change missing line net by one and transaction ID. Also supply outstanding DLQ as control | Original and unrelated replacement both `RESOLVED`. Outstanding DLQ refused. M02 |
| A02. Four committed sequences require four tax rows | Native copied partial restore. Scan exact newer and older candidates via `evaluate_restored` | 4 `INVALID` with two missing history rows. 2 `VERIFIED` |
| A03. Foreign evidence identity cannot establish this run | Same native tables, different expected run UUID, original evidence | `UNVERIFIABLE` at mapping, before monetary comparison |
| A04. Pin must designate the physical table | Substitute tax restore UUID in memory, retain its actual location and snapshot | `UNVERIFIABLE` |
| A05. Identical replay harmless, conflicting version blocks | Extend revision window and checkpoint by one, duplicate first live delivery, then change gross by one | 2 verified for duplicate. Conflict `INVALID`, Kafka disagreement |
| A06. Relevant input beyond the group fence is unproven | Set live checkpoint offset to zero, keep real completed rows | `UNVERIFIABLE`, input not checkpointed |
| A07. Conflicting baseline delivery within closed input must block | Append a changed copy of line 1 after exclusive baseline fence, advance checkpoint, no quarantine. Fresh native evaluator with synthetic in-memory capture | 2 `VERIFIED`. C02. No claim that this altered capture passed an existing M5 checksum |
| A08. A remaining unknown precludes “all defective” | Exercise `assess` with the native invalid 4 and an absent evidence store for 2. Inject successful isolation flag for this aggregation test | Individual verdicts correct. Overall `INVALID`, no cut, held. M01 |
| A09. A report selecting a rejected cut must fail | Change only `selected_cut` in copied partial assessment from 2 to 4. Actual M6 plan, immutable plan load, starting report, approval and read. No direct ledger writes here | **Activated rejected cut 4**. Header/line/tax counts 4/9/2. Two projected headers. C01 |
| A10. Corrupt active manifest must not be served | After A09, inject a separate SQLite body fault, changing cut to 99 without changing ID. Call checked read | Returned 99. H01. This requires ledger damage or an out-of-band write |
| A11. Loss after verification must prevent approval | Restore assessment bytes. Independent clean ledger and plan. Save and remove one header Parquet object only from disposable challenge bucket after recording anchor | Approval refused, no active pointer. Saved object in `saved-challenge.parquet` |
| A12. Standalone CLI must catch a contradictory redelivery | Copied staged native warehouse, original state and independent proof. Retain all positions, change baseline tax duplicate at offset 4 from 303 to 304 | Both control and mutated run certified 4, all reported checks passed. C02 |

A03–A08 use real reopened storage with local input perturbations. A09 used the implementation methods invoked by the CLI, in a single operator session. It did not invoke a lower-level activation shortcut. A10 deliberately damages only W's challenge ledger after A09. The resulting challenge database is not a healthy demo. Do not reuse it. A11 did not touch the approved object store.

**Independent evidence check.** Run `& $py -B crosscheck.py` from W. The script imports no project modules. It verified that the original partial assessment selected 2 and rejected 4, and compared the three table identifiers, UUIDs, schema IDs and snapshot IDs with the activated manifest. Reversing only the known A10 cut change in memory reproduced the exact recorded activation digest. The persisted starting report `e651258ba62c7b70909e7fabe9148554b79b4456897c7e85d9144bfec1fe11a9` still pairs 4 with the original selected evaluation for 2. Separately, reversing just the one-fils mutation in memory made the A12 capture identical to the retained source. `crosscheck.log` also records both fresh retry ledgers, the monitored activation history and equality of the copied regression bundles to the original files.

## 9. Evidence and trust-model assessment

The committed order is per source/run. `business.write_invoice` locks the counter row, checks request equality for retries, increments transactionally, inserts all roles, validates exact totals and populates the outbox from those rows. Unique request and revision constraints and unique write XID restrict identity and prevent multiple new revisions in one transaction. Rollback unwinds the increment. The run lock costs concurrency. A source writer submitting financially consistent but semantically wrong data can establish wrong truth.

The auditor selects the run cut and restricted outbox columns under a single repeatable-read snapshot. Export validates the committed prefix and existing publications, then flushes data before the manifest. Temporary files, fsync, non-replacing Windows write-through move and a cooperative lock protect ordinary interrupted publication. Canonical encoding, exact filenames, field sets, SHA-256, row counts, range continuity, UUIDs, schema and amount validation apply on reopen. Explicit empty and unknown are different. A verified earlier prefix can survive a damaged later range. A hidden suffix cannot establish a later head.

`aegis/validation.py:12–147` inspects integral Arrow values, range and nulls, records duplicate keys before normalization, unions role IDs, aggregates lines with exact Python integers and checks gross = net + tax and net = 20 × tax. `aegis/evidence.py:8–48` compares the union of physical and reference keys. No portfolio total overrides a discrepancy. M1 depends on a truthful completeness declaration, including deliberate empty cuts. M2 projects latest states for batch verification. M4–M6 additionally compare the **entire historical prefix**, so losing a superseded revision cannot be concealed by its replacement.

The trusted elements are source procedure and identities, auditor access, preserved manifests and sealed inventory, the closed-input attestation and the controlled operator environment. The Kafka payload path is distinct from the audit path, though both share the source transaction and host. Digests attest consistency relative to a trusted copy. They provide no independent signature, external time authority or protection against coordinated replacement. M6's starting selection error requires far less than such compromise. It crosses a validation boundary using an ordinary inconsistent assessment.

## 10. Streaming and Iceberg storage assessment

**CDC and ordering.** The connector uses pgoutput, an explicit publication and retained slot, initial snapshot and transaction metadata. Kafka Connect holds offsets. The transaction topic and three business topics carry source identity and WAL-related coordinates. Live processing and controlled replay of previously captured messages are separate paths. `lab/aegis_cdc.py:57–86` limits retained slot WAL to 256 MB. Kafka retention must preserve the capture from offset zero. `partition_window`, `raw_records` and `capture_closed` reject truncated or gapped reads and recheck high watermarks. They assume partition 0 is the entire configured topic and producers have stopped. Stable high watermarks alone cannot prove permanent closure.

**Assembly.** The M3 key is the source prefix. Internal maps use XID, business identities and deadlines. The state machine accepts reordered slots, validates matching keys, header/lines/tax, collection order, counts, boundary times and LSN order, catches integer overflow and quarantines incomplete, conflicting or reused identities. Event-time lateness is diagnostic. Processing-time deadlines drive expiry. M4 keys by run, seals the baseline at an exclusive offset and holds later complete revisions behind gaps. Its live writer does check for contradictory baseline repeats at J/`HistoryAssembly.java:116–127`. Offline verification loses that check.

**Restart.** F/`RevisionJob.java:117–154` configures two-second checkpoints, three retained, filesystem recovery, no automatic restart and an at-least-once Kafka sink. In `runs/m3-b4/flink-before-interruption.log` offset 4 left XID 9001 with five stored events and checkpoint 2 completed. `flink-restored.log` says `RESTORED true` and processes offset 5 with six events. `m3-results.json` records different PIDs 1884 and 5572 and the checkpoint path. This is credible retained JVM recovery evidence. It does not test every crash window or guarantee end-to-end exactly-once delivery.

**History.** Iceberg v2 schemas use stable field IDs and identifiers. `aegis/history.py:44–159,212–251` resolves exact UUID/location, snapshot, summary, schema, files and sequence coverage. It compares each physical header and tax by sequence and each line by sequence and slot, retaining multiplicity and checking invoice/revision IDs and integer fils. Extra rows within scope fail. Rows outside the filtered source/run/cut are outside this proof. Writer preflight and starting-prefix loading additionally read unfiltered rows. Currency, input kind, version and timestamp shape are contract checks. M2 does not attest the business occurrence timestamp or evolved purchase reference.

M4 is snapshot-specific. It does not reconstruct the entire physical parent chain as M6 replay does. M5 adds original Flink group/job/operator/checkpoint metadata, restored UUID separation, scope binding, schema, full-row and object digests, endpoint override and path checks down through manifests. Its logical copy can have a different physical history. `runs/m4-staged-final/partial-commit-observed.json` records checkpoint 3, group offsets 4/3 and a held tax table. The associated `partial-cross-table-commit.json` rejects 4 and selects 2. A checkpoint can coexist with partial history. The staged maintenance results and Java `HistoryMaintenance.java` support a four-to-one header data-file rewrite with retained pins. Expired metadata, snapshots, manifests, objects or retention tags can defeat reopening. No general retention service was demonstrated.

## 11. Recovery, replay and publication safety assessment

**Search.** `aegis/planner.py:44–118` diagnoses a mixed latest view without treating it as a common batch. It traverses declared versions in descending order, counts common candidates against its budget and distinguishes a stopped search. The historical engine tries declared pin triples newest first. M5 normally offers 4 and 2. It cannot discover an unlisted 3. A failed 4 says nothing about 2. There is no binary search or monotonicity assumption. The highest proven candidate is relative to the frozen inventory, readable objects and evidence. Read failures can leave room for a verified older cut. A stopped search or failed isolation returns `SEARCH_INCOMPLETE` with no selection. The supervisor at `lab/m5_demo.py:254–278` synthesizes a held result for a timed-out child. Some malformed setup inputs can raise before a structured verdict. No approval on such an exception was observed. M01 affects explanations when no candidate passes.

**Isolation.** M5 checks primary ports, Flink PIDs, namespace inventory, different storage directories and inability to read a sampled primary path through recovery storage. FileIO is rebound to the expected endpoint. `aegis/recovery.py:19–50,75–124` checks roots, ambiguous paths and references. The retained reference-leak scenario demonstrates rejection of a primary path. This is logical isolation with trusted configuration and local inventory. A failing sample read is not a universal access-control proof. The restore reader has excess privileges (M03). The replay writer uses separate run-specific storage and a namespace derived from the plan. It never needs to append to the restored tables. The new M5 copies protected the original service state.

**Replay.** A plan checks source/run, recovery run, scenario, capture digest and audit references. Its replay interval is starting cut + 1 through the attested head. Unknown head, insufficient capture, missing proof or unresolved conflicts impede execution. `aegis/replay_plan.py:22–73` requires a supported live payload with integer amounts, event count, stable identity, valid timestamp, ordered first occurrences and increasing WAL boundaries. Identical deliveries retain offsets in one transaction unit. The plan includes destination, contract versions, pins and payload identities. Load reconstructs it and compares exact canonical bytes. This detects plan edits but faithfully repeats a faulty initial derivation (C01).

`aegis/replay.py:53–135` checks destination properties and schema, walks current parent ancestry and refuses extra or missing ancestors and unexpected append properties. It compares the complete current rows, including repeats, with expected write units and bounds inter-table progress. The ledger records intent before append. The authoritative retry observation is the physical history. The tested callback left sequence 3 header intent alone in SQLite, while storage contained header units 2 and 3 and only unit 2 for lines and tax. Retry reconciled **4** existing table writes and made **5** commits. A second execution reconciled **9** and made **0**. An unexpected appended row then prevented verification. This is persuasive within the controlled writer model. It does not establish fencing of independent processes, protection against catalog replacement or automatic recovery from every divergent branch.

**Recheck.** The writer's own content equality is supplemented by the M4 independent audit comparison. Four headers, nine lines, four taxes and revision counts 101×1, 202×2, 303×1 produce three current invoices at cut 4 in this fixture. The verifier compares revision identity, exact amounts, expected slots and multiplicity before projection. The source is independent. The post-repair implementation shares M4 code and its blind spots.

**Redrive.** The retained drill withheld one actual Debezium line for sequence 2, let a 5 s Flink deadline expire, kept the original rejected input and DLQ, then used a new worker and Kafka input, checked the output against the retained revision and M2 proof, repeated delivery and introduced a later conflict. `late_or_reused_xid` remained held. The harness compares actual isolated inputs at `lab/m6_redrive.py:93–103`. A01 shows that its helper alone cannot establish that a claimed replacement line produced the output. No code consumes this resolution to erase unrelated M5 conflicts. This is a scoped demonstration, without a general DLQ release mechanism.

**Activation.** The two application calls to `ReplayLedger.activate` are approval and rollback. Approval checks report digest, source and recovery IDs, plan, kind, latest report for that plan/kind, proof, selected pins and projection. It rejects empty operator text, repeat activation and ordinary downgrade. Rollback revalidates the previously activated report with latest freshness relaxed, then checks the previous pointer inside the transaction. The SQLite code uses foreign keys, FULL synchronization, `BEGIN IMMEDIATE`, an activation record and one pointer upsert. A second connection sees the old complete manifest until commit. There is no distributed transaction spanning the three tables. The workspace lock is cooperative. Proof reads occur before the SQL transaction, so concurrent out-of-band changes invalidate the assumption.

The public ledger primitive checks identity and previous-pointer mechanics, not proof. The concurrency test at `tests/test_m6.py:145–159` uses arbitrary bodies intentionally. Any in-process caller with write access can bypass application controls. The normal checked reader revalidates a report but does not bind the body it returns to that proof (H01). `active` is a metadata lookup. `read-active` reopens proof. Neither is an authenticated multi-user service. All observed actual business release statuses were `HELD`.

## 12. Independently recalculated benchmark assessment

### Method and measured counts

From W, run the following with a fresh bounded output. `recalc.py` uses only standard-library parsing and arithmetic. It reads the original artifacts without writing to their directories.

```powershell
& $py recalc.py
& $py -m lab.m7_benchmark --config small.json --output small-result.json
& $py recalc.py
```

I joined `D:\AEGIS\runs\m7-benchmark\results.json` to `benchmarks/results/samples.csv` in publication order, checked every field including eight-decimal timing serialization, verified the configuration and reconstructed the summary without importing harness scoring. All **1,860 rows** agreed. Each scale has ten scenarios × three policies × 31 executions. Exactly 60 warm-ups and 1,800 measured executions are present. Each cell has indices −1, 0…29 and identical decisions across repetitions. All **520** published medians and p95 values matched full-precision raw data. For 30 measured values the median averages sorted positions 15 and 16 and nearest-rank p95 uses position 29. See `recalc.log`. The fresh 1,000-invoice rerun with one warm-up and one measured repetition per cell matched all correctness summaries. Its timings are not estimates. No 100,000-invoice job ran.

| Per scale, identical results at 1k and 10k | Aggregate A | Internal B | Independent C |
|---|---:|---:|---:|
| Declared valid / invalid / unknown | 7 / 6 / 1 | 7 / 6 / 1 | 7 / 6 / 1 |
| Visited / declared | 11/14 | 12/14 | 13/14 |
| Accepted known invalid | 6/6 | 4/6 | 0/6 |
| Explicit false rejects / declared valid | 0/7 | 0/7 | 0/7 |
| Explicit false rejects / visited fully evidenced valid | 0/2 | 0/3 | 0/4 |
| Unverifiable candidates / unvisited candidates | 1 / 3 | 1 / 2 | 3 / 1 |
| Selections without required proof / 10 | 3 | 2 | 0 |
| Wrong selections or wrong absences / 10 | 8 | 6 | 0 |
| Stale selections / incomplete searches | 0 / 0 | 0 / 0 | 0 / 1 |

Six invalid newest cases are mixed, line swap, coordinated swap, omission, fallback and interrupted. Fallback and interrupted reuse the coordinated mutation. They are scenario instances, not six independent fault families. Valid truth includes the clean newest, two valid but unproved newest and four older candidates. The unreadable latest snapshot is unknown. All six invalid cases were visited by each policy. The declared-valid denominator includes unvisited older cuts and both proof-deficient cases. This is disclosed in `docs/M7_BENCHMARKS.md:3–18`. The narrower guide denominator changes exposure, not the observed zero numerator. An explicit invalid verdict counts as rejection. An inability to prove is recorded separately. For interrupted, the target is no selection under budget, even though an older valid candidate exists.

| Clean verification, milliseconds, median / p95 | A | B | C |
|---|---:|---:|---:|
| 1,000 | 21.5 / 25.4 | 42.2 / 59.6 | 63.8 / 76.5 |
| 10,000 | 21.8 / 42.8 | 219.4 / 559.8 | 480.7 / 1,110.9 |

**Credibility.** `lab/m7_benchmark.py:27–104,118–185,208–293` specifies truth by construction, supplies the same pins, seed and budgets, rotates policy order and uses a new uncached reader. Expected answers are separate from execution. C uses M1, including its extra diagnostic work on mixed versions. The mixed observation replaces rank 2 in the outcome map. The unavailable uniform V2 is not another measured fault. C's planner and timed wrapper do more work than A/B. This is a policy comparison, not an isolated cost of hashing. A has relative counts and portfolio arithmetic only. An independently known count could detect omission. B adds relationships and fixed slots in this fixture. C compares against source rows created before alteration. Absence of false accepts here does not test C01 or C02.

The timed boundary surrounds policy evaluation, including snapshot reads and comparison. It excludes fixture construction, service recovery and persistence of reports. CPU is process time. Search, read and comparison timers overlap. The platform record says Windows 11 build 26300, Python 3.13.7, NumPy 2.3.5, PyArrow 25.0.0 and PyIceberg 0.12.0. The owner identifies an i5-8300H, four cores/eight threads and 8 GB. Nothing establishes a controlled cold cache or exclusive machine. Lifetime peak working sets 124,411,904 and 159,387,648 bytes include preceding work. Each fixture has 132 files including 24 Parquet, occupying 482,886 and 2,260,450 bytes by length. Physical bytes read are unknown. The 10k C median grew about 7.53× and p95 about 14.52×. Background interference cannot be quantified from these samples.

**Native comparison.** `lab/m7_history_comparison.py:77–118` checks isolation and bundle digests then invokes the actual M5 `assess` and `evaluate_restored` for C. This is distinct from the M1 latency sample. The 21 retained rows in `native-cases.json` show wrong selections of 4/7, 3/7 and 0/7. A missed the superseded omission, B caught it, both accepted misassigned invoices and unproved clean data. C recovered older valid points and correctly held interrupted search. I inspected these records and reran targeted native verification, without regenerating the whole seven-case comparison.

### Native incident measurements

All three published JSON objects exactly matched the corresponding local `timed-drill.json` files. See `benchmarks/results/native-recovery*.json`, `runs/m6-m7-{observed,timed,monitored}` and `lab/m7_drill.py:18–94`.

| Attempt | First smoke-tested read | Repaired smoke-tested read | Known transaction gap |
|---|---:|---:|---|
| Original monitored failure | 28.50 s | No repaired read | 2 → unknown |
| Original standalone | 31.90 s | 67.34 s | 2 → 0 |
| Original monitored success | 32.53 s | 73.13 s | 2 → 0 |
| Separate audit validation, W/runs/m6-mon | 28.37 s | 81.62 s | 2 → 0 |

The clock begins with a prepared incident, before recovery service reopen. Source generation, disaster copying and preparation are excluded. All three original first reads meet the configured 120 s objective arithmetically, including the attempt whose repair failed. That attempt is marked unrecovered for full repair. Its original report `runs/m6-m7-observed/report-405e5c8ce3b2fb7afa08ac20dc0b7e2afbcff288cb16740235b7f38a7b3ed523.json` corroborates a denied multipart operation. Root cause is unresolved. The success runs use split sessions. The configuration records objectives but this one M7 commit cannot independently establish when they were chosen.

Successful repairs moved from verified 2 toward attested head 4, made nine table commits, smoke-tested 4 and rolled back to 2. Zero missing transactions describes the repaired verified target. After rollback the active read deliberately trails by two. Approval is scripted and human delay unknown. Neither occurrence nor outbox timestamps establish a commit-time RPO. The sample cannot support tail-latency or reliability promises. README's clean medians and narrow candidate counts agree. It links the qualifications and makes no native SLA claim. Its broad description of verified approval needs qualification pending C01 and C02.

## 13. Observability assessment

The collector at `lab/m7_monitor.py:40–174` reads retained assessments and opens SQLite in `mode=ro` inside a read transaction. It filters reports and pointer by source/run when an assessment is available. It is an observer of recorded state. It does not recompute financial truth or verify every ledger digest. Attempt counts are workspace totals. Later failed attempts can coexist with a prior recorded verified cut. Untrusted or mismatched artifacts can mislead an operator. The dashboard cannot authorize approval.

The first assessment supplies source frontier, timing and captured reject counts. Per-role progress requires a complete sequence set in a verified pin. Gap uses the latest recorded verified cut. Refusals are retained top-level outcomes by bounded reason. Verdict, phase, role, channel, source, reason and status use bounded labels. No per-invoice series are needed. Timestamps separate collection time from report file modification, recorded replay creation and approval. File time is an imperfect freshness signal. Missing measurements are generally omitted, availability flags stay explicit, and a known empty DLQ may legitimately be zero. Pending availability 0 means no live Flink observation. Only an exact matching repaired report can supply the recorded sink commit timestamp.

The original `benchmarks/results/monitor-{before,after}.prom` and `benchmarks/results/monitor-validation.json` record one dashboard and 19 distinct expressions. I ran the actual stack from W using the preinstalled binaries and new state.

```powershell
& $py -u -m lab.m7_monitor_stack validate --m5-root runs/m5-full-03 --m5-run-id 20f4c272-f5c0-48d0-b4ad-df2e07461102 --workspace runs/m6-mon --output monitor --prometheus D:\AEGIS\.venv\monitoring\prometheus-3.17.0.windows-amd64\prometheus.exe --grafana D:\AEGIS\.venv\monitoring\grafana-v12.1.0
```

Fresh `monitor/pre.prom`, `monitor/post.prom` and `monitor/validation.json` show a provisioned dashboard, 19 queries via Grafana, healthy scrape, active 2 → 4 → 2, source 4, verified 4 after repair, three verified roles at 4, gap 0 to verified, active 2 after rollback, one proof refusal and held 1. Grafana logged missing optional plugin/alerting provisioning directories. Dashboard and datasource provisioning succeeded. No alerting test is claimed.

`monitoring/prometheus.yml` scrapes 127.0.0.1:9467 every second. Server code and startup logs support loopback exporter, Prometheus 9097 and Grafana 3097 with anonymous Viewer. The **validation harness** deliberately calls a scripted drill. The exporter, scrape and dashboard have no authority in the verifier or publisher. PostgreSQL, Kafka listeners, Connect, SeaweedFS and Flink REST are configured for loopback in `lab/aegis_postgres.py:38–62`, `lab/aegis_cdc.py:117–183`, `lab/m4a_services.py:154–176` and both Java job configurations. I did not independently inventory every ephemeral JVM socket or test reachability from another host.

## 14. CI and reproducibility assessment

**Hosted status was verified as failed.** The public GitHub Actions API returned two completed push runs for the audited SHA. [Run 52447385076](https://github.com/saeed4mer/AEGIS/actions/runs/52447385076/job/162244842494) and [run 52447385591](https://github.com/saeed4mer/AEGIS/actions/runs/52447385591/job/162244843350) each passed checkout, Python setup and dependency installation, then failed the combined probe/regression step with exit 1. The public job-log requests returned HTTP 403. The exact failing command, assertion and cause are unverified. An action runtime deprecation annotation does not explain the failed step. `docs/M7_COMPLETION.md:69–77` records pre-push status and local results only. Query used for independent status:

```powershell
Invoke-RestMethod 'https://api.github.com/repos/saeed4mer/AEGIS/actions/runs?head_sha=2759a0122d44d3c16bfd32499d3da62250ca62ca'
```

`.github/workflows/quality.yml:1–45` targets windows-2025 with a 15-minute limit, Python 3.13.7, both requirements files, pip check, SHA-256-gated PostgreSQL extraction, same-drive TMP/TEMP, standalone probe and unittest discovery. The designed portable matrix is **50 executed, 5 skipped** if it reaches completion without roots. This is not an observed hosted test total. Kafka, Flink, native warehouses, full timed drills and monitoring are manual. No hosted artifact upload preserves per-stage results.

The Python pins and three Maven POMs separate the processor, maintenance client and writer. Operations documents specify PostgreSQL 17.12, Temurin 21.0.13.1+2, Maven 3.9.11, Kafka 4.1.1, Debezium 3.4.3.Final, Flink 2.1.3, Kafka connector 5.0.0-2.1, Iceberg 1.12.0 and SeaweedFS 4.59. I checked local archive SHA-256 values against repository text for PostgreSQL, JDK, Maven, Kafka, Debezium, SeaweedFS, Prometheus and Grafana. This tests agreement with recorded pins. It does not independently authenticate publishers, extracted files or precompiled classes. No dependency downloads, Maven rebuild or package installation were required.

The quickest probe is reproducible with the existing venv. Full operation also needs `requirements-m3a.txt`, native directories and builds from the linked M3A, M3, M4A and M4 instructions. The retained UUIDs in §7 are local conveniences. A fresh checkout must generate its own all-scenario M5 root and dedicated M6 redrive output before enabling the five gated methods. Set the redrive variable to the directory containing `redrive-report.json`, not its parent. Keep paths short, reserve fixed ports, use fresh roots, keep temp storage on the repository drive, and allow separate service startups. The demo's three minutes presume staged artifacts. Profile setup, operator response and service start times separately.

`lab/aegis_postgres.py`, `lab/aegis_cdc.py`, `lab/m3_stream.py`, `lab/m4a_services.py` and `lab/m7_monitor_stack.py` use readiness tests, subprocess supervision and bounded shutdown. Context managers, Windows process groups, log files and dedicated temporary directories improve cleanup. Host session restrictions can prevent Java directory checks. Startup failures before entering a context deserve explicit stop checks. The continuous commands were launched from the original repository root, using W for data and temporary storage.

```powershell
Set-Location D:\AEGIS
& .venv/Scripts/python.exe -u -m lab.m4b_continuous --root runs/final-audit/live
& .venv/Scripts/python.exe -u -m lab.m4b_continuous --root runs/final-audit/live-retry
```

The first launch failed at Flink's upload-directory writability check, recorded in `W/live/source/flink-m4b-continuous.log`. The approved ordinary Windows user retry used the same builds in a new directory. **The continuous run succeeded.** In `W/live-retry/source/connect.console.log` the PostgreSQL connector completed its snapshot. `source/flink-m4b-continuous.log` shows business records and transaction boundaries. `writer/flink-continuous.log` shows the ordered emissions. Commits 2 and 3 reached all three tables. The harness stopped Connect and PostgreSQL before the final bounded comparison. It retained Kafka and storage for the remaining capture and read steps.

`W/live-retry/continuous-observed.json` records writer checkpoint 6. `capture.json` closed with four baseline rows and two live revisions, matching group offsets 4 and 2, and empty DLQ and quarantine. `candidate-3.json` names header `2721347302730830145`, lines `1091505045206090994` and tax `1815505958473624521`. Each records sequences 1–3 at checkpoint 6. `continuous-history.json` has nine passing checks, selected 3, release held. This establishes actual CDC-to-history operation on this host. Recovery from the separate retained M5 incident is a different run. The supervisor exited successfully and subsequent bounded loopback probes found no responding configured pipeline, warehouse or monitoring endpoint.

## 15. Repository hygiene assessment

I used `git status --short --branch`, `git log --oneline --decorate`, `git tag -n`, `git ls-files`, `git rev-list --objects --all`, `git cat-file --batch`, `git check-ignore runs/final-audit/` and a local name/content review. From the repository root, `& .venv/Scripts/python.exe -B runs/final-audit/hygiene.py` records tag ancestry, archive checks and redacted indicators. The original `hygiene.log` predates this report. Subsequent checks confirmed that only this report was added outside ignored paths.

157 reachable blob objects across 108 unique recorded paths were checked. The largest blob was 202,543 bytes, the published samples CSV. No suspect private key, token, literal credential, embedded connection secret, personal email or local user-profile path surfaced in the targeted checks. No tracked native binary, database, warehouse, large archive, private environment file or runtime fixture surfaced. The CDC example and benchmark files are small intended synthetic evidence. This is a bounded inspection of reachable local history and tracked content, excluding author attribution. It cannot establish absence of all secrets. No content went to an external scanner.

`.gitignore` excludes venv, caches, local credentials, runs and warehouse output. The ignored work area contains local test credentials and disposable databases. Keep it private. No source control operations staged, committed, pushed or rewrote history.

## 16. Findings ordered by severity

Each entry gives a testable correction. No correction was implemented.

### C01 · Critical · High confidence · M6 starting approval

**Expected.** The fresh newest verified evaluation, declared cut, selected object, snapshot triples, projected rows and activated target must designate the same candidate.

**Observed.** `lab/m6_recovery.py:75–119` obtains `starting` from a mutable scalar. The fresh loop breaks on a different candidate and compares its evaluation only with `assessment["selected"]`. `aegis/replay_plan.py:75–82,109–122` compares the scalar to the candidate chosen by that same scalar. Loading and fresh approval at `lab/m6_recovery.py:122–130,162–195` repeat this split. Mapping integrity checks establish that the physical copy is unchanged, even when it is the intentionally defective copy.

**Reproduction and consequence.** A09 in `W/challenge.py` changes only top-level `selected_cut` from 2 to 4 in the disposable `partial/assessment.json`. The nested selection remains 2. Use the equivalent normal CLI sequence `plan --dry-run --scenario partial`, `anchor --plan-id <id>`, `approve --report-id <id> --operator audit`, `read-active` under `python -m lab.m6_recovery --m5-root <copy> --m5-run-id <uuid> --workspace <fresh>`. The observed plan began `b69ec920`, manifest `b1f58713`. All three pins matched the rejected candidate, headers `8952433433963623871`, lines `1320027755354072373`, tax `2350387160088583987`. Cut 4 had two missing tax records and its attached assessment was version 2. This occurred before A10 touched SQLite. Approval was explicit but unsupported by proof. Normal business release stayed held.

**Minimum correction and regression.** Retain the winning candidate alongside its fresh evaluation, derive cut and pins only from it and reject any disagreement with the complete saved selection. Recheck these invariants for the anchor, approval, checked read and rollback. Exercise the single-field mutation in both directions, a swapped pin and the original partial control. No invalid case may create a publishable report or change the pointer.

### C02 · Critical · High confidence · M4 closed baseline conflict

**Expected.** Within the declared closed capture, a stable key with a different normalized payload at or below the proposed cut must prevent certification, including delivery after the initial baseline fence. See `docs/M4_COMPLETION.md:25–28` and guide pp. 13 and 18.

**Observed.** `aegis/history_coverage.py:75–99` verifies the position and checkpoint then omits every baseline record at offset ≥ baseline_end from the comparison in `aegis/m3.py:16–66`. The offline verifier relies on a separate quarantine entry to expose a contradictory repeat. `aegis/history.py:226–251` can report full success despite contradictory retained input.

**Reproduction and consequence.** A12, `& $py -u fence.py` from W, calls `lab/m4b_stream.py:294–301` as a CLI. The genuine staged capture already had a duplicate at offset 4. Baseline end was 4, capture end and group offset both 5. Replacing only that repeated tax value 303 with 304 kept its key and start/end unchanged. Both runs returned 0 and `VERIFIED` for cut 4. This is a false conflict-free certification on real snapshots with a synthetic capture fault. It did not change the warehouse or demonstrate that a healthy live Flink writer would omit the quarantine. Existing sealed M5 input digests would reject a post-seal edit. A07 isolated the same rule below that protection.

**Minimum correction and regression.** Freeze baseline membership at the fence. Compare each subsequent relevant baseline row with its original canonical row and reject new slots, disagreements or unscopable records without relying on quarantine. Cover exact repeats, one-fils differences, novel slots, lagging offsets and scoped conflicts in both the direct verifier and plan gate.

### H01 · High · High confidence · M6 checked manifest reads

**Expected.** Any served manifest must match its stored identity and the exact report that was freshly revalidated.

**Observed.** `aegis/replay_ledger.py:92–104` decodes the active row directly, bypassing the digest check used by `manifest(id)`. `lab/m6_recovery.py:206–213,244–249` verifies the report by ID but returns the independently decoded body. A10 in `challenge.py` changed just that body to cut 99 without changing its ID. `read_active()` served 99. The test deliberately simulates local state corruption. It does not establish a second ordinary activation route or a way for a read-only client to modify SQLite.

**Consequence, correction and regression.** Consumers can receive a false cut or unrelated table references alongside real checked data. Select the stored ID and body atomically, validate the digest and compare identity, cut, tables, catalog, namespace and evidence with the checked report before serving or reactivating. Corrupt one field in an otherwise healthy ledger and assert refusal, including same-report pin substitution. Retain the concurrent-reader test.

### M01 · Medium · High confidence · M4/M5 terminal verdict precedence

**Expected.** Guide p. 16 reserves `INVALID` for all-defective candidates. Material unknowns with no passing cut require `UNVERIFIABLE`.

**Observed and impact.** `aegis/history.py:201–203` and `aegis/recovery.py:219–223` use any invalid evaluation. A08 combined invalid 4 with unproved 2 and got `INVALID`. No selection, release held. Operators may rebuild data when recovering proof would suffice. M1 already uses an all-invalid convention at `aegis/planner.py:111–114`.

**Correction and regression.** Share one nonempty all-invalid aggregation rule. Test both orderings of invalid/unknown, empty, all-invalid, verified fallback and interrupted cases.

### M02 · Medium · High confidence · M6 redrive proof helper

**Expected.** The missing event being bound must be the event that fills this transaction's missing slot with the expected row and amount.

**Observed and impact.** `aegis/redrive.py:8–22,25–55` reduces input to slot and row metadata, checks table, run and sequence but does not tie the missing line's transaction token and amount to the retained revision. A01 changed the transaction ID and added one fils while holding the legitimate output fixed. The function returned `RESOLVED`. The actual lab separately publishes and compares the inputs at `lab/m6_redrive.py:83–103`. No automatic consumption of this helper as a general clearance was found. The risk concerns attribution and offline reuse.

**Correction and regression.** Check the precise token, row key, expected line index/net and applicable ordering against the buffered event set and output, or require and verify the exact captured input that fed the worker. Reject substitution of XID, line, amount or source while keeping output fixed. Preserve blocking for later conflicts.

### M03 · Medium · High confidence · M5 verifier access scope

**Expected.** Guide p. 15 calls for read-only access to drill data and separate output access.

**Observed and impact.** Static trace from `lab/m5_demo.py:207–223` and `lab/m6_recovery.py:51–69` to `lab/m4a_services.py:52–99` shows the verifier loading the same instance credentials granting catalog Admin and bucket Read/Write/List used for preparation. Bucket separation protects the primary. The restore itself lacks a privilege-enforced read boundary. No unintended mutation by normal verification was observed.

**Correction and regression.** Give assessment clients a separately scoped read-only credential or enforce a read-only gateway for that phase. Test successful snapshot reads, denied append/delete/catalog mutation on a disposable namespace and continued ability to write reports.

### M04 · Medium · High confidence in failing status, cause unknown · M7 hosted checks

**Expected.** The advertised portable gate should complete on the configured Windows runner. **Observed.** Both linked jobs in §14 failed at `.github/workflows/quality.yml:38–45`. The local suite cannot establish clean-host success. This is a demonstrated delivery gap. It does not identify a failing financial invariant.

**Correction and regression.** Retrieve authenticated job logs, separate the probe and unittest steps and retain redacted test output on failure. Correct only the demonstrated runner or test dependency and require a clean hosted run showing expected discovery and explicit skips. Preserve the native checks separately.

### L01 · Low · High confidence · M7 benchmark output reuse

**Expected.** Reproduction should preserve existing observations by default. **Observed.** `README.md:21` and `docs/M7_BENCHMARKS.md:23–24` reuse the retained raw output and tracked publication paths. `lab/m7_benchmark.py:279–292` writes in a finally block, even after a failed scale. `lab/m7_publish_benchmarks.py:20–32` opens outputs for replacement. Static inspection only. I did not overwrite these files.

**Impact, correction and regression.** A routine rerun could obscure prior raw measurements or dirty the checkout. Use fresh run-specific example paths and refuse existing destinations unless replacement is explicit. Test with a sentinel file and a simulated failed scale.

## 17. Weighted technical score

| Category | Score | Reason for deductions |
|---|---:|---|
| Architectural integrity | 13/15 | Useful independent paths and bounded state owners. Reader privileges and repeated cross-layer selection logic weaken separation |
| Data correctness and independent evidence | 18/25 | Strong historical checks, but C02 permits contradictory input and M01 overstates certainty |
| Streaming and storage reliability | 11/15 | Real replayable stream and partial-commit evidence. Quarantine reliance, M02 proof gap and limited restart coverage |
| Recovery, replay and publication safety | 10/20 | Strong physical retry evidence. C01 defeats selection binding and H01 weakens checked reads |
| Testing and benchmark credibility | 9/10 | Raw statistics and controls agree. Missing adversarial controls at the publication boundary and shared test oracles |
| Reproducibility and operational quality | 7/10 | Documented native setup and real monitoring. Hosted failures, brittle startup requirements and output reuse |
| Portfolio and interview defensibility | 4/5 | Substantial original engineering exercise. Safe-publication claim requires correction |
| **Total** | **72/100** | **Critical gates override the score** |

This is reviewer judgment about engineering quality, not a probability of correctness. A confirmed unsafe activation alone prevents acceptance.

## 18. Validated strengths

1. The initial experiment supplies a precise counterexample with an independently predictable fallback, including a balanced but wrong mutation.
2. The outbox, distinct auditor and typed history allow stronger conclusions than a self-consistent latest view. A dropped earlier revision matters even when the final invoice is correct.
3. The native drills exercise real protocol and storage boundaries. A partial table commit can survive a successful checkpoint. Physical reconciliation across the ledger observation gap is particularly well tested.
4. The benchmark publishes small inspectable raw observations, distinguishes missing evidence and includes a failed native attempt. The monitoring drill proves that a healthy verified target and the currently approved read can differ.

### Engineering choices and 10× outlook

These are projections for measurement, not additional observed failures. The ADRs in `docs/M7_ADRS.md` explain most costs. No 100k run was performed.

| Decision and value | Likely pressure at 10× | First measurement |
|---|---|---|
| Per-run serialized allocation makes committed sequence gaps meaningful | Concurrent writers wait on the counter row | Lock wait time, transactions/s and commit p95 by writer count |
| Full-image outbox permits independent reconstruction | Re-reading full prefix and holding JSON/Arrow copies increases export lag and memory | Export wall time, prefix bytes and peak working set by history size |
| Kafka keeps offset-addressable inputs for recovery | Broker retention or slot WAL cap overtakes a stopped reader | Oldest retained offset, lag in bytes/time, slot lag and longest recoverable pause |
| Flink keyed assembly handles reordering and timers | One hot source/run key, growing completed state, deadline scans and pending gaps | State bytes, buffered age, expiry rate, throughput and backpressure |
| Filesystem checkpoints preserve incomplete transactions | Duration approaches two-second cadence, retained data consumes disk | Duration percentiles, alignment, checkpoint bytes and restore time |
| Independent Iceberg tables retain exact history | Small-file growth, expensive manifest walks and more retention pins | Files/commit, planning vs read time and pinned bytes before/after compaction |
| Descending exact candidate search avoids monotonicity assumptions | Full scans repeat across failed candidates, roughly candidates × prefix size | Evaluations per search, rows and object opens per attempt, peak RSS |
| Writer rechecks committed units against physical rows | Repeated growing-prefix scans can approach quadratic cumulative rows in gap length | Rows rescanned per appended revision, S3 requests and retry time |
| SQLite serializes local activation cheaply | Proof checks dominate latency, one writer and growing reports limit concurrency | Lock wait, transaction duration, validation time and ledger bytes separately |
| Shared laptop enables a reproducible bounded lab | Combined memory pressure and disk contention, one physical failure domain | Peak total private bytes, paging, free disk and concurrent service I/O |

The measured 1k-to-10k latency increase supports prioritizing verification cost. It does not rank the other bottlenecks experimentally. For the four-revision example alone, two Flink jobs, a second Kafka boundary and three service configurations are expensive. They earn their place by enabling independent consumer restart, capture inspection and isolated replay. The first simplification should be a single representation of a proved candidate and shared verdict rules, preserving the distinct evidence path.

## 19. Explicit limitations and unverified claims

- This audit covers local synthetic data and the declared source and cut contract. It does not establish physical resilience, multi-host consensus, regulatory conformance, production capacity, reliable time-based RPO, real operator latency or exactly-once end-to-end delivery.
- I did not reinstall the toolchain, compile every Java class, recreate every historical milestone fixture, repeat the full 1,860-sample benchmark or rerun the original Flink process kill, staged compaction and full DLQ generation. Retained native artifacts support those historical claims with less confidence than a new run.
- The precise hosted regression cause and original multipart denial cause are unresolved. No remote success is inferred. A12 models contradictory retained input with no corresponding quarantine, not a demonstrated spontaneous broker or Flink failure. A10 assumes damage to the control database. A09 requires no such damage.
- No evidence indicates an oracle keyed to the expected financial outcome inside the core verifier. Cut constants, invoice IDs and scripted expectations appear in fixture producers, tests and `lab/m7_drill.py:18–45`. They limit workload generality. M6 intentionally requires a prepared M5 scenario. Java and Python duplicate parts of the event contract. Future schema changes need cross-language fixtures.
- File paths, fixed ports, a cooperative writer lock and prebuilt runtime layout make reproduction sensitive to Windows context. A successful local run does not make a fresh clone self-contained. No external service, physical host-loss test, dbt project or public dashboard is part of the demonstrated system.

## 20. Required remediation

1. **Block further trust in starting-manifest activation** until C01 is corrected and a prior-pointer-preservation test covers the rejected newer candidate. Review any saved manifest by independently comparing its cut, all three pins and the fresh selected evaluation.
2. **Enforce the complete capture rule** in C02. Run the genuine duplicate control and both adversarial variants through M4, M5 and M6. Check that C02 fails closed even with an empty quarantine channel.
3. **Bind manifest reads to their checked report** under H01. Preserve atomic reader behavior and revalidate rollback against the manifest itself.
4. Resolve M01–M04 or explicitly disposition remaining bounded limitations. Narrow the redrive helper's trust assumptions, enforce least privilege, preserve output history and obtain a green hosted portable run. Re-run the unchanged negative controls and one full native interruption/retry/approval/rollback sequence on the corrected commit before reconsidering acceptance.

No fixes were made during the audit.

## 21. Portfolio and resume verdict

**Worth keeping, with a restricted claim today.** The business problem is meaningful. Coordinated corruption and historical omission make this substantially deeper than moving API data into tables. The use of CDC, state, manifests, independently retained evidence and fault injection has a concrete purpose. The benchmark supports incremental value on these specific faults. It says little about failure rates in the field.

This is strong enough to replace a weaker portfolio pipeline as an **experimental recovery-verification lab** if the open findings travel with it. I would defer presenting it as a completed safe recovery system until C01, C02 and H01 are fixed and independently retested and the hosted failure is understood. An interviewer should ask who vouches for the source head, why the audit is independent, how every redelivery is checked, what survives a checkpoint, what happens between append and ledger observation, what exactly gets approved, and why the reported denominators are fair. The owner should be able to reproduce the counterexamples and explain the code in §23 without relying on milestone prose.

**Exclude these claims from a resume**

- Guaranteed latest safe recovery, guaranteed correct publication, zero false accepts generally or universal corruption detection.
- Exactly-once end-to-end delivery, atomic multi-table Iceberg commit, fully automated DLQ resolution or automatic write failover.
- Enterprise DR, host-loss protection, multi-region availability, tamper-proof evidence, financial certification or production readiness.
- Proven zero time-based RPO, guaranteed sub-120-second recovery, human response timing or a statistically established recovery p95.
- Measured 100k performance, physical bytes scanned, a green hosted suite, all 55 tests running in CI, live Flink monitoring or dbt integration.

## 22. Three preliminary evidence-backed resume bullets

- Built a synthetic Iceberg recovery experiment in which all 216 restore combinations balanced at portfolio level while 210 contained invoice discrepancies.
- Compared three verification policies on 1,000 and 10,000 invoices across 1,800 measured executions. Independent source comparison rejected all six known-invalid cases at each scale.
- Tested isolated Iceberg replay after an interruption between a table commit and ledger recording. Retry reconciled four existing writes, completed five and repeated with zero additional table commits.

## 23. Important source files the owner should study

| Read in order | Be ready to explain |
|---|---|
| `lab/iceberg_restore_probe.py`, `aegis/planner.py`, `validation.py` and `evidence.py` under aegis | How cancellation hides errors, why complete expected keys matter, and why common versions constrain fallback |
| `aegis/m2/schema.sql`, `source.py`, `exporter.py`, `store.py` | Row locks vs sequences, privilege boundaries, manifest-last publication and proof frontiers |
| `lab/aegis_cdc.py`, F/`Contract.java`, `Assemble.java`, `RevisionJob.java` | Snapshot vs WAL membership, processing time, XID reuse and manual checkpoint restore |
| J/`HistoryAssembly.java`, `HistoryJob.java`, `lab/m4b_stream.py`, `aegis/history_coverage.py` | Different meanings of baseline fence, closed high watermark and consumed offset, including C02 |
| `aegis/history.py`, `recovery.py`, `lab/m5_demo.py` | Pinned historical equality, object reachability, proof vs unknown and declared search space |
| `aegis/replay_plan.py`, `replay.py`, `redrive.py`, `replay_ledger.py`, `lab/m6_recovery.py` | Physical truth after uncertain commit, report identity and the two separate bindings missed by C01 and H01 |
| `lab/m7_benchmark.py`, `m7_history_comparison.py`, `m7_drill.py`, `m7_monitor.py` | Oracle, denominators, scripted clocks, verified vs active and missing observations |

## 24. Final disposition

**FAIL — REMEDIATION REQUIRED.** The approval path activated a demonstrably incomplete target and the capture verifier certified an unresolved contradiction. Strong positive controls and genuine infrastructure do not override those safety gates.

### Master-conversation handoff

> Audited `main` / `m7-complete` at `2759a0122d44d3c16bfd32499d3da62250ca62ca`. **FAIL — REMEDIATION REQUIRED, 72/100.** Findings total 2 critical, 1 high, 4 medium and 1 low. Full repeat 55 passed, 0 failed, 0 skipped after correcting one omitted audit-copy file. Both hosted checks failed, exact log cause unknown. Fresh native work included PostgreSQL, Iceberg, SeaweedFS replay/retry, checked reads, approval and rollback, Prometheus and Grafana, plus live Debezium, Kafka and both Flink jobs on retry. Reproduced 216/210, verified all 1,860 benchmark rows and demonstrated zero extra commits on repeat. M6 approved invalid cut 4 using cut-2 proof. M4 ignored contradictory post-fence input. A damaged manifest body also escaped checked reads. Bind the exact winning pins and report, check all baseline repeats, validate manifest identity, rerun negative controls and resolve hosted checks. Defensible as an experimental portfolio lab only. Business release stays held. Report at `D:\AEGIS\docs\FINAL_TECHNICAL_AUDIT.md`. No fixes, commits or tag changes.
