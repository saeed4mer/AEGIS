# Project AEGIS | M0 completion report

**Status: complete.** The original experiment ran successfully twice, all recovery outcomes matched the reference, two regression tests passed, and the repository documentation records how to reproduce the result.

## Tasks completed

1. Initialized a local Git repository at D:/AEGIS and isolated the Python dependencies in .venv.
2. Preserved the supplied probe byte for byte, installed its declared dependency versions and ran it as a standalone script twice.
3. Compared the observed results with the reference outcomes and investigated the physical snapshot count.
4. Added deterministic regression coverage for the experiment output and native Iceberg metadata and data files.
5. Updated the project specification, status, run instructions and handoff.

## Repository structure and files created

```text
AEGIS/
  .gitattributes                 Preserves the original probe bytes across Git checkouts
  .gitignore                     Excludes the virtual environment and Python caches
  AGENTS.md                      Project instructions and milestone scope
  PROJECT_SPEC.md                Business problem, experiment and limitations
  PROJECT_STATUS.md              Current milestone status
  README.md                      Setup and reproduction commands
  HANDOFF.md                     Review and authorization boundary
  requirements.txt               Pinned runtime dependencies
  lab/
    iceberg_restore_probe.py      Unchanged copy of the supplied script
  tests/
    test_restore_probe.py        Regression tests
  docs/
    M0_COMPLETION.md             This report
```

The original attachment and the project guide were left in place. The approved M0 baseline is tracked in the local Git repository.

## Actual experimental output

Both standalone runs exited with code 0 and produced identical output.

```text
6/5/6: AED 1,050,525.00, 999 mismatches, chose batch 5
216 combinations passed global checks, 210 failed per-invoice checks.
Incorrect choices against known latest common good batch: 0
Altered batch 7: 0 internal mismatches, source comparison chose 6
Missing independent source evidence: refused to certify.
```

All 216 combinations passed both aggregate checks. Exactly 210 had per-invoice mismatches. The V6/V5/V6 case selected V5, the newest common batch with matching source rows. Batch 7 passed internal reconciliation and was skipped when its recovered data failed the source comparison.

## Tests and evidence

| Check | Observed result |
| --- | --- |
| test_reference_outcomes | Passed. Matches all five output lines from an actual run. |
| test_reads_real_iceberg_snapshots | Passed. Checks 18 historical snapshot reads and 3 batch-7 reads against catalog metadata, parent links, manifest lists, local Parquet files and expected row counts. |
| unittest summary | 2 tests passed in 2.073 seconds in the final recorded run. |
| pip check | No broken requirements found. All runtime dependency versions matched requirements.txt. |
| Original and repository copy | Same SHA-256 digest shown below. |

```text
7D9D138BEC9F58870ABF3BD76E836551CCD25524A867C7DB2BD9826B076019F3
```

The verification commands are in the [README](../README.md). The snapshot test observes the original function calls while allowing every read to go through PyIceberg. It then reopens each table through its catalog and reads the recorded snapshot IDs again.

## Environment and dependencies

The shell had access to Windows build 26300, eight logical processors, and both C: and D:. The workspace was on D:. The experiment used 64-bit Python 3.13.7, pip 25.2, Git for Windows 2.51.1 and the standard-library unittest runner. It used NumPy 2.3.5, PyArrow 25.0.0, PyIceberg 0.12.0 with its SQLite extra and SQLAlchemy 2.1.10. The [dependency file](../requirements.txt) records the complete runtime package versions. The catalog was in-memory SQLite and data files were stored temporarily on D:. Package installation accessed PyPI. Experiment execution stayed local.

## Deviations and limitations

- Python 3.13.7 was the available local interpreter and is within the probe's declared range. The guide's Python 3.12 run used PyArrow 25.0.1. This run used PyArrow 25.0.0, the version pinned in the supplied script. Python 3.12 was not exercised in this environment. Dependency management used venv and pip.
- The fixture reads 18 complete historical versions across three tables. PyIceberg 0.12.0 also records a delete snapshot before the append snapshot for each full overwrite. The observed metadata before batch 7 therefore contains 11 snapshots per table, or 33 overall. The complete run including batch 7 has 13 snapshots per table, or 39 overall. The 15 intermediate delete snapshots in the initial history do not enter the 216 combinations.
- The source comparison uses a complete synthetic reference held in memory and shares the fixture generator with the recovery side. A real recovery would require durable evidence outside the failed system. The probe does not model evidence retention, recovery time, network replication or regional failover.
- This is a single deterministic experiment with fixed row counts and synthetic tax. The measured mismatch rate is specific to this test design. M1 and later platform work are outside M0.

## What the experiment demonstrated

If one customer's invoice is too high and another's is too low by the same amount, a grand total can still look correct. The probe made that happen by taking the latest available copy of each of three related tables. Checking each invoice caught the mixed-version errors. Batch 7 showed another failure mode. All three tables agreed with each other because the same mistake appeared in each of them. Only comparing them with a separately held record of the intended invoice data revealed the error.
