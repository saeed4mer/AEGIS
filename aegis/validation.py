"""Validate the invoice schema, record keys and relational integrity."""

from contextlib import closing
import sqlite3

import pyarrow as pa

from .models import FIELDS, KEY_WIDTH
from .reporting import Check, Finding


RECONCILE = """
WITH line_totals AS (
    SELECT id, exact_sum(net) AS net
    FROM lines
    GROUP BY id
), invoice_ids AS (
    SELECT id FROM headers
    UNION SELECT id FROM line_totals
    UNION SELECT id FROM tax
)
SELECT invoice_ids.id, headers.gross, line_totals.net, tax.tax
FROM invoice_ids
LEFT JOIN headers USING (id)
LEFT JOIN line_totals USING (id)
LEFT JOIN tax USING (id)
ORDER BY invoice_ids.id
"""


class ExactSum:
    """SQLite SUM can overflow. Return decimal text after summing exact integers."""

    def __init__(self):
        self.total = 0

    def step(self, value):
        self.total += value

    def finalize(self):
        return str(self.total)


def inspect_records(frames):
    """Return keyed, normalized records and schema/value/key findings."""
    findings = []
    records = {role: {} for role in FIELDS}
    for role, fields in FIELDS.items():
        frame = frames.get(role)
        if not isinstance(frame, pa.Table):
            findings.append(Finding("missing_or_invalid_table", role))
            continue
        if sorted(frame.column_names) != sorted(fields):
            findings.append(Finding("schema_fields_mismatch", role, details={
                "expected": list(fields), "actual": frame.column_names,
            }))
            continue
        columns = frame.select(fields)
        for name in fields:
            data_type = columns.schema.field(name).type
            if not pa.types.is_integer(data_type):
                findings.append(Finding("non_integer_field", role, details={
                    "field": name, "type": str(data_type),
                }))
        width = KEY_WIDTH[role]
        for index, values in enumerate(zip(*(column.to_pylist() for column in columns))):
            key = values[:width]
            invoice_id = key[0] if type(key[0]) is int else None
            line_number = key[1] if width == 2 and type(key[1]) is int else None
            bad_values = [
                Finding("null_value" if value is None else "invalid_integer_value",
                        role, invoice_id, line_number, {"field": name, "row_index": index})
                for name, value in zip(fields, values)
                if type(value) is not int or not -(2**63) <= value < 2**63
            ]
            if bad_values:
                findings.extend(bad_values)
                continue
            if key in records[role]:
                findings.append(Finding("duplicate_key", role, invoice_id, line_number,
                                        {"row_index": index}))
                continue
            records[role][key] = values[-1]

    return records, Check.assessed("schema_values_and_keys", findings)


def reconcile(records):
    """Join the three relations and check coverage and exact invoice arithmetic."""
    coverage = []
    totals = []
    taxes = []
    with closing(sqlite3.connect(":memory:")) as db:
        db.create_aggregate("exact_sum", 1, ExactSum)
        db.executescript("""
            CREATE TABLE headers (id INTEGER PRIMARY KEY, gross INTEGER);
            CREATE TABLE lines (id INTEGER, line INTEGER, net INTEGER, PRIMARY KEY (id, line));
            CREATE TABLE tax (id INTEGER PRIMARY KEY, tax INTEGER);
        """)
        for role, fields in FIELDS.items():
            placeholders = ", ".join("?" for _ in fields)
            db.executemany(f"INSERT INTO {role} VALUES ({placeholders})",
                           ((*key, amount) for key, amount in records[role].items()))
        for invoice_id, gross, net_text, tax in db.execute(RECONCILE):
            if gross is None:
                coverage.append(Finding("missing_header", "headers", invoice_id))
            if net_text is None:
                coverage.append(Finding("missing_lines", "lines", invoice_id))
            if tax is None:
                coverage.append(Finding("missing_tax", "tax", invoice_id))
            if net_text is None or tax is None:
                continue
            net = int(net_text)
            if gross is not None and gross != net + tax:
                totals.append(Finding("incorrect_gross", "headers", invoice_id, details={
                    "expected": net + tax, "actual": gross,
                }))
            # Synthetic M0 rule: exactly 5%, without rounding or allowances.
            if net != 20 * tax:
                taxes.append(Finding("incorrect_synthetic_tax", "tax", invoice_id, details={
                    "net": net, "actual_tax": tax, "required_net_multiple_of_tax": 20,
                }))
        for invoice_id, line in db.execute("""
            SELECT lines.id, lines.line FROM lines
            LEFT JOIN headers USING (id) WHERE headers.id IS NULL ORDER BY lines.id, lines.line
        """):
            coverage.append(Finding("orphan_line", "lines", invoice_id, line))
        for (invoice_id,) in db.execute("""
            SELECT tax.id FROM tax LEFT JOIN headers USING (id) WHERE headers.id IS NULL ORDER BY tax.id
        """):
            coverage.append(Finding("orphan_tax", "tax", invoice_id))
    return [
        Check.assessed("record_coverage", coverage),
        Check.assessed("invoice_totals", totals),
        Check.assessed("synthetic_tax", taxes),
    ]


def validate_records(frames):
    records, structure = inspect_records(frames)
    checks = [structure]
    if structure.status == "PASS":
        checks.extend(reconcile(records))
    else:
        checks.extend(Check(name, "SKIPPED") for name in
                      ("record_coverage", "invoice_totals", "synthetic_tax"))
    return records, checks
