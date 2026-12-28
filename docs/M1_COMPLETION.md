# Project AEGIS | M1 completion report

M1 is implemented and ready for review in the AEGIS master conversation. The reusable verifier checked all 216 original recovery combinations with zero incorrect approvals. Both original M0 tests and all 15 M1 tests passed.

## What AEGIS checks

If one invoice is overstated and another is understated by the same amount, the grand total can still look right. AEGIS checks each invoice against its own lines and tax. It also compares the exact records with a separately supplied source. When an incorrect amount appears consistently in all three recovered tables, the independent comparison is what exposes the error.

An Iceberg snapshot describes the contents of one table at one point. A logical business version ties together one complete snapshot from each of the three tables. Overwrites can create an intermediate snapshot that contains only the result of the delete step. AEGIS uses the supplied business inventory to decide which physical snapshots can be candidates.

## Components and decisions

| Module | Responsibility |
| --- | --- |
| `aegis/models.py` | Defines the three record schemas, snapshot identities, version inventories and evidence contract. |
| `aegis/snapshots.py` | Loads the named Iceberg table, checks the requested snapshot ID against metadata and reads that exact snapshot into Arrow. |
| `aegis/validation.py` | Checks schema, nulls, integer ranges and key uniqueness. In-memory SQLite groups line items by invoice and joins headers, lines and tax. Python integer arithmetic checks money. |
| `aegis/evidence.py` | Checks the coverage declaration and integrity of the independent reference before comparing key sets and amounts. |
| `aegis/planner.py` | Inspects explicit version availability, evaluates complete points in descending order and records rejected or unavailable versions above the selection. |
| `aegis/reporting.py` | Defines the verdicts and findings, and renders JSON and terminal summaries. |
| `aegis/demo.py` and `aegis/__main__.py` | Build the disposable synthetic warehouse and run the documented CLI against the verifier. |

- The engine uses an explicit version map instead of inferring completeness from Iceberg snapshot order or operation type. The demo records the exact IDs after complete writes and identifies its intermediate overwrite snapshots separately. A known intermediate ID is rejected even if entered in the complete map. When configured, the reader checks the version recorded in snapshot metadata as well.
- Arrow carries typed source rows and SQLite runs the relational joins without another dependency or service. Keys and stored amounts must fit signed 64-bit integers. SQLite's built-in integer sum can overflow, so AEGIS accumulates line totals using Python integers and returns them from the SQLite aggregate as decimal text. Gross and tax checks also use exact integers.
- The supported fields are `headers(id, gross)`, `lines(id, line, net)` and `tax(id, tax)`. The schema accepts field reordering and integer widths within range. It rejects extra, missing or duplicate fields. Keys are invoice ID for headers and tax and the pair of invoice ID and line number for lines. Source row order has no effect on comparison.
- The synthetic M0 equations are `gross = sum(net) + tax` and `sum(net) = 20 × tax`. The tax check requires exactly 5% in integer fils without rounding or allowances. Its coverage is limited to the synthetic fixture rule.
- The reader is uncached by default. The local multi-scenario demo and exhaustive suite cap the optional cache at 21 snapshot reads and use it only against a fixed warehouse. Findings retain affected identities, so memory and output grow with the number of differences.

## Recovery selection

1. For each role, take the explicitly available logical version set. Intersect the three sets. A version present in just one or two sets is recorded as unavailable wherever it is missing. Gaps can make the newest common version older than the smallest per-table maximum.
2. If all three latest table views are present but at different versions, inspect them as a diagnostic observation. Only a common logical version can be selected.
3. Try common versions from highest to lowest. The exact snapshot ID must be present in the named table and its data must be readable. Schema, uniqueness, related records, arithmetic and evidence comparison must all pass. Related records are checked even when reference evidence is absent, provided the snapshot reads and structural checks pass.
4. Stop at the first verified version. Missing evidence or an unreadable newer candidate is logged and permits fallback to an older provable point. If no common point passes, refuse certification. If an interruption, candidate budget or unexpected evaluation error stops the search, report `SEARCH_INCOMPLETE`.

Reference input must cover all three tables, identify a source and explicitly attest completeness. A malformed or internally inconsistent reference cannot certify a candidate. A structurally valid subset that omits the same invoices from all three reference tables can appear internally consistent. The caller's completeness declaration is therefore part of the trust boundary. The same rule allows a deliberately empty version with an explicitly complete empty reference.

## Report schema

JSON uses schema version `1`. `scenario` identifies the run. `inventory` lists version-to-ID mappings and known intermediate IDs by table role. Each entry in `candidates` records its logical version, named tables, physical IDs, verdict, evidence status and check outcomes. Entries with an `inventory` failure document a version skipped because a table is missing. `observed_mix` is the optional diagnostic for mismatched latest versions. `selected` contains the verified point or `null`.

Checks use `PASS`, `FAIL` or `SKIPPED`. Findings carry a code, table role, invoice ID and line number when known. Amount conflicts carry expected and actual fils. Exact Iceberg snapshot IDs are strings in JSON to preserve precision through common consumers. Evidence statuses are `AVAILABLE`, `MISSING`, `PARTIAL`, `INVALID` and `NOT_APPLICABLE` for the mixed diagnostic.

| Verdict | Meaning |
| --- | --- |
| `VERIFIED` | A complete point passed all checks with independent evidence. |
| `INVALID` | A candidate failed a data check. At report level a completed search reached only invalid common candidates. |
| `UNVERIFIABLE` | A point lacks a required snapshot or usable evidence. At report level no point verified and at least one common point, or the inventory itself, could not support a determination. |
| `SEARCH_INCOMPLETE` | Candidate evaluation stopped before the newest verified point could be established. `search_note` records the reason. |

`verification_seconds` measures the engine run. `recovery_seconds` and `transaction_loss` are `null`. The recommendation is advisory and `release_status` is always `HELD`. The verifier has no table write, restore or release operation.

## Actual CLI output

The following terminal output came from `python -m aegis all` in the pinned environment.

```text
clean | VERIFIED | selected V6 | release HELD
  V6: VERIFIED
  Use V6 as the recovery point for review.

mixed | VERIFIED | selected V5 | release HELD
  Observed V6/V5/V6: INVALID
  V6: UNVERIFIABLE (version_unavailable)
  V5: VERIFIED
  Use V5 as the recovery point for review.

corrupted | VERIFIED | selected V6 | release HELD
  V7: INVALID (conflicting_amount)
  V6: VERIFIED
  Use V6 as the recovery point for review.

missing-evidence | UNVERIFIABLE | selected none | release HELD
  V7: UNVERIFIABLE (missing_evidence)
  V6: UNVERIFIABLE (missing_evidence)
  V5: UNVERIFIABLE (missing_evidence)
  V4: UNVERIFIABLE (missing_evidence)
  V3: UNVERIFIABLE (missing_evidence)
  V2: UNVERIFIABLE (missing_evidence)
  V1: UNVERIFIABLE (missing_evidence)
  Refuse certification. No recovery point could be verified.

history-gaps | VERIFIED | selected V2 | release HELD
  Observed V6/V5/V6: INVALID
  V6: UNVERIFIABLE (version_unavailable)
  V5: UNVERIFIABLE (version_unavailable)
  V4: UNVERIFIABLE (version_unavailable)
  V3: UNVERIFIABLE (version_unavailable)
  V2: VERIFIED
  Use V2 as the recovery point for review.
```

`all --format json` parsed as five reports and exited with code `2`. In that invocation the engine measured 0.112, 0.161, 0.226, 0.418 and 0.205 seconds respectively. A standalone `clean` invocation exited with code `0`. The command `corrupted --max-candidates 1` exited with code `3` and produced the following.

```text
corrupted | SEARCH_INCOMPLETE | selected none | release HELD
  V7: INVALID (conflicting_amount)
  Candidate evaluation limit reached before V6.
  Hold release. The newest verified recovery point could not be established.
```

## Verification

- Before implementation, the two M0 tests passed in 4.110 seconds. The standalone M0 probe reproduced all five approved output lines. Its aggregate totals matched in all 216 combinations, including AED 1,050,525.00 for V6/V5/V6. The original probe SHA-256 is `7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3`.
- The final Windows and Python 3.13.7 test run passed 17 tests in 37.344 seconds. Through the reusable engine, all 216 selections matched the expected common version. All 210 mixed views failed invoice-level checks. V6/V5/V6 had 999 inconsistent invoices. Corrupted V7 passed arithmetic checks and failed independent comparison for invoices 1 and 2.
- Tests also cover literal handwritten expectations, duplicate keys, missing and orphaned rows, nulls and schema failures, extra records, swapped amounts, missing and partial references, no common or valid candidate, known intermediate IDs, invalid and wrong snapshot IDs, incomplete search and exact JSON identities. The unreadable snapshot test deleted the V6 header Parquet file in a disposable warehouse and verified fallback to V5.
- All runs used the existing pins and local resources. `pip check` reported no broken requirements. The [README](../README.md) gives reproduction commands and the Python entry point.

## Limits and follow-on integration

The demonstration's expected data is generated before tampering and kept separately in memory. It shares the M0 fixture generator with the demonstration data. The small handwritten tests independently specify rows and expected findings. M1 trusts the caller to bind evidence to the correct business version, to declare full coverage accurately and to supply table mappings from a trustworthy source. It cannot infer evidence provenance or recover missing warehouse files.

The verifier materializes full snapshots and references locally. Throughput and memory behavior at production scale, production UAE tax compliance, restore timing and transaction loss remain unmeasured or outside the implemented contract. The CLI provides fixed synthetic scenarios. The Python API accepts caller-supplied catalogs, inventories and reference data.

A later integration can read immutable, durable reference records and their coverage metadata into `Evidence`. A streaming consumer can maintain a commit-to-snapshot map and expose only business versions whose three table writes are complete. A recovery job can pass that map and the independent reference into this verifier and persist the resulting report for release review. These interfaces are the M1 handoff points. M2 requires separate authorization.
