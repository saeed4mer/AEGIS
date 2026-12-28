"""Check independent coverage and compare monetary values by record identity."""

from .models import FIELDS
from .reporting import Check, Finding
from .validation import validate_records


def validate_evidence(evidence):
    if evidence is None:
        return "MISSING", None, [Check.assessed("reference", [Finding("missing_evidence")])]
    missing = sorted(FIELDS.keys() - evidence.records.keys())
    if evidence.complete is not True or not evidence.source.strip() or missing:
        check = Check.assessed("reference", [Finding("partial_evidence", details={
            "complete_attestation": evidence.complete, "missing_tables": missing,
            "source_identified": bool(evidence.source.strip()),
        })])
        return "PARTIAL", None, [check]
    records, checks = validate_records(evidence.records)
    for check in checks:
        check.name = "reference_" + check.name
    if any(check.status != "PASS" for check in checks):
        return "INVALID", None, checks
    return "AVAILABLE", records, checks


def compare_records(actual, expected):
    differences = []
    missing_invoices = expected["headers"].keys() - actual["headers"].keys()
    unexpected_invoices = actual["headers"].keys() - expected["headers"].keys()
    for key in sorted(missing_invoices):
        differences.append(Finding("missing_invoice", "headers", key[0]))
    for key in sorted(unexpected_invoices):
        differences.append(Finding("unexpected_invoice", "headers", key[0]))
    for role, actual_rows in actual.items():
        expected_rows = expected[role]
        for key in sorted(actual_rows.keys() | expected_rows.keys()):
            if role == "headers" and (key not in actual_rows or key not in expected_rows):
                continue  # Coverage for invoice headers is already recorded above.
            line = key[1] if role == "lines" else None
            if key not in actual_rows:
                differences.append(Finding("missing_expected_record", role, key[0], line))
            elif key not in expected_rows:
                differences.append(Finding("unexpected_record", role, key[0], line))
            elif actual_rows[key] != expected_rows[key]:
                differences.append(Finding("conflicting_amount", role, key[0], line, {
                    "field": FIELDS[role][-1], "expected": expected_rows[key], "actual": actual_rows[key],
                }))
    return Check.assessed("reference_comparison", differences)
