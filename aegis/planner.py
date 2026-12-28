"""Evaluate complete logical recovery points in descending version order."""

from time import perf_counter

from .evidence import compare_records, validate_evidence
from .models import FIELDS
from .reporting import Check, Evaluation, Finding, Report, Verdict
from .snapshots import SnapshotReadError
from .validation import validate_records


def evaluate(reader, histories, refs, version, evidence):
    if version is None:
        evidence_status, expected, checks = "NOT_APPLICABLE", None, []
    else:
        evidence_status, expected, checks = validate_evidence(evidence)

    frames = {}
    read_errors = []
    for role, ref in refs.items():
        try:
            frames[role] = reader.read(ref, histories[role])
        except SnapshotReadError as exc:
            read_errors.append(Finding(exc.code, role, details={"message": str(exc)}))
    checks.append(Check.assessed("snapshot_reads", read_errors))
    verdict = Verdict.UNVERIFIABLE
    if not read_errors:
        actual, integrity = validate_records(frames)
        checks.extend(integrity)
        comparison = Check("reference_comparison", "SKIPPED")
        if expected is not None and integrity[0].status == "PASS":
            comparison = compare_records(actual, expected)
        checks.append(comparison)
        if any(check.status == "FAIL" for check in [*integrity, comparison]):
            verdict = Verdict.INVALID
        elif comparison.status == "PASS":
            verdict = Verdict.VERIFIED
    else:
        checks.extend(Check(name, "SKIPPED") for name in
                      ("schema_values_and_keys", "record_coverage", "invoice_totals",
                       "synthetic_tax", "reference_comparison"))
    return Evaluation(version, refs, verdict, evidence_status, checks,
                      evidence.source if evidence else None)


def verify(scenario, reader, histories, evidence_by_version, *, max_candidates=None):
    """Inspect the declared inventory. An optional budget limits common-version evaluations."""
    if set(histories) != FIELDS.keys():
        raise ValueError("Inventory must contain headers, lines and tax")
    if len({history.table for history in histories.values()}) != len(FIELDS):
        raise ValueError("Each role must use a distinct Iceberg table")
    if max_candidates is not None and (type(max_candidates) is not int or max_candidates < 0):
        raise ValueError("Candidate budget must be a non-negative integer")

    start = perf_counter()
    available = {role: set(histories[role].complete) for role in FIELDS}
    common = set.intersection(*available.values())
    inventory = {
        role: {
            "table": histories[role].table,
            "complete": {
                version: str(snapshot_id)
                for version, snapshot_id in sorted(histories[role].complete.items())
            },
            "intermediate_snapshot_ids": [str(sid) for sid in sorted(histories[role].intermediate)],
        }
        for role in FIELDS
    }
    latest = {role: histories[role].ref(max(versions))
              for role, versions in available.items() if versions}
    evaluations = []
    observed = None
    selected = None
    search_note = None
    evaluated_count = 0

    try:
        if len(latest) == len(FIELDS) and len({ref.version for ref in latest.values()}) > 1:
            observed = evaluate(reader, histories, latest, None, None)
        for version in sorted(set.union(*available.values()), reverse=True):
            refs = {role: histories[role].ref(version)
                    for role, versions in available.items() if version in versions}
            if version not in common:
                missing = [Finding("version_unavailable", role) for role in FIELDS if role not in refs]
                evidence = evidence_by_version.get(version)
                evidence_status, _, evidence_checks = validate_evidence(evidence)
                evaluations.append(Evaluation(version, refs, Verdict.UNVERIFIABLE, evidence_status,
                                              [Check.assessed("inventory", missing), *evidence_checks],
                                              evidence.source if evidence else None))
                continue
            if max_candidates is not None and evaluated_count >= max_candidates:
                search_note = f"Candidate evaluation limit reached before V{version}."
                break
            result = evaluate(reader, histories, refs, version, evidence_by_version.get(version))
            evaluations.append(result)
            evaluated_count += 1
            if result.verdict == Verdict.VERIFIED:
                selected = result
                break
    except KeyboardInterrupt:
        search_note = "Candidate search interrupted."
    except Exception as exc:
        search_note = f"Candidate search failed ({type(exc).__name__}: {exc})."

    if search_note:
        verdict = Verdict.SEARCH_INCOMPLETE
        recommendation = "Hold release. The newest verified recovery point could not be established."
    elif selected:
        verdict = Verdict.VERIFIED
        recommendation = f"Use V{selected.version} as the recovery point for review."
    else:
        complete = [item for item in evaluations if item.version in common]
        all_invalid = complete and all(item.verdict == Verdict.INVALID for item in complete)
        verdict = Verdict.INVALID if all_invalid else Verdict.UNVERIFIABLE
        recommendation = "Refuse certification. No recovery point could be verified."

    return Report(scenario, verdict, inventory, evaluations, observed, selected,
                  perf_counter() - start, recommendation, search_note)
