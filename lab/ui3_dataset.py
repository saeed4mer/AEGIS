"""Parse bounded, line-level synthetic invoice CSVs for the local intake lab."""

from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
from io import StringIO
import random
import re

FIELDS = ("invoice_id", "line_number", "net_fils", "tax_fils", "gross_fils", "currency")
MAX_BYTES = 256 * 1024
MAX_ROWS = 1_000
MAX_INVOICES = 200
MAX_LINES = 50
MAX_INT = 2**63 - 1
MAX_ISSUES = 60
MAX_PREVIEW = 10


@dataclass(frozen=True)
class Invoice:
    id: int
    lines: tuple[int, ...]
    tax: int
    gross: int


@dataclass
class Assessment:
    headers: list[str]
    mapping: dict
    preview: list
    stats: dict
    issues: list
    invoices: tuple[Invoice, ...]

    def report(self):
        return {
            "headers": self.headers, "mapping": self.mapping, "preview": self.preview,
            "stats": self.stats, "issues": self.issues, "ready": bool(self.invoices),
        }


class Findings:
    def __init__(self):
        self.counts = Counter()
        self.issues = []

    def add(self, kind, message, *, row=None, field=None):
        self.counts[kind] += 1
        if len(self.issues) < MAX_ISSUES:
            self.issues.append({"kind": kind, "message": message, "row": row, "field": field})


def read_csv(text, findings):
    if len(text.encode("utf-8")) > MAX_BYTES:
        findings.add("schema", "Use a CSV no larger than 256 KiB.")
        return [], []
    if "\0" in text:
        findings.add("schema", "Use a UTF-8 text CSV without NUL characters.")
        return [], []

    reader = csv.reader(StringIO(text.removeprefix("\ufeff"), newline=""), strict=True)
    headers, rows = [], []
    try:
        headers = [label.strip() for label in next(reader, [])]
        if not headers or any(not label or len(label) > 80 or not label.isprintable() for label in headers):
            findings.add("schema", "Provide one header row with a name for every column.", row=1)
            return [], []
        if len(headers) > 40 or len({label.casefold() for label in headers}) != len(headers):
            findings.add("schema", "Use at most 40 uniquely named columns.", row=1)
            return [], []

        while True:
            number = reader.line_num + 1
            row = next(reader, None)
            if row is None:
                break
            if not row:
                continue
            if len(rows) >= MAX_ROWS:
                findings.add("schema", f"Use at most {MAX_ROWS:,} invoice line rows.", row=number)
                break
            rows.append((number, row))
    except csv.Error:
        findings.add("schema", "Malformed CSV. Check quotes, separators, and field lengths.", row=reader.line_num or 1)
    if headers and not rows:
        findings.add("missing", "Add at least one invoice line below the header.")
    return headers, rows


def map_headers(headers, provided, findings):
    names = defaultdict(list)
    for index, label in enumerate(headers):
        names[re.sub(r"[\s-]+", "_", label.casefold())].append(index)
    mapping = {field: names[field][0] if len(names[field]) == 1 else None for field in FIELDS}
    if provided is not None:
        for field in FIELDS:
            index = provided.get(field)
            mapping[field] = index if type(index) is int and 0 <= index < len(headers) else None
    if not headers:
        return mapping, False
    assigned = [index for index in mapping.values() if index is not None]
    for field, index in mapping.items():
        if index is None:
            findings.add("schema", "Choose a CSV column for this field.", field=field)
        elif assigned.count(index) > 1:
            findings.add("schema", "Choose a different column for each field.", field=field)
    return mapping, len(set(assigned)) == len(FIELDS)


def parse_values(cells, row, findings):
    values = {}
    for field, value in cells.items():
        if not value:
            findings.add("missing", "Enter a value.", row=row, field=field)
        elif field == "currency":
            if value == "AED":
                values[field] = value
            else:
                findings.add("invalid", "Use AED for the currency.", row=row, field=field)
        else:
            upper = MAX_LINES if field == "line_number" else MAX_INT
            lower = 1 if field in ("invoice_id", "line_number") else 0
            if re.fullmatch(r"[0-9]{1,19}", value) and lower <= int(value) <= upper:
                values[field] = int(value)
            else:
                rule = (
                    f"Use a line number from 1 to {MAX_LINES}." if field == "line_number" else
                    "Use a positive 64-bit integer invoice ID." if field == "invoice_id" else
                    "Use a nonnegative 64-bit integer amount in fils."
                )
                findings.add("invalid", rule, row=row, field=field)
    return values


def collect_lines(headers, rows, mapping, findings):
    groups = defaultdict(list)
    known_ids, seen, blocked = set(), set(), set()
    preview = []
    for number, row in rows:
        if len(row) != len(headers):
            findings.add("schema", f"Expected {len(headers)} columns, found {len(row)}.", row=number)
            continue
        cells = {field: row[index].strip() for field, index in mapping.items()}
        if len(preview) < MAX_PREVIEW:
            preview.append({"row": number, **{field: value[:80] for field, value in cells.items()}})
        values = parse_values(cells, number, findings)
        invoice_id = values.get("invoice_id")
        if invoice_id is None:
            continue
        known_ids.add(invoice_id)
        line = values.get("line_number")
        if line is not None:
            key = (invoice_id, line)
            if key in seen:
                findings.add("duplicates", "This invoice and line number already appear in the file.",
                             row=number, field="line_number")
                blocked.add(invoice_id)
            seen.add(key)
        if len(values) == len(FIELDS):
            groups[invoice_id].append((number, values))
        else:
            blocked.add(invoice_id)
    return groups, known_ids, blocked, preview


def normalize_invoice(invoice_id, group, findings):
    number, first = group[0]
    tax, gross = first["tax_fils"], first["gross_fils"]
    ordered = sorted((line["line_number"], line["net_fils"]) for _, line in group)
    if [line for line, _ in ordered] != list(range(1, len(ordered) + 1)):
        findings.add("invalid", f"Invoice {invoice_id} needs consecutive lines starting at 1.",
                     row=number, field="line_number")
    if any((line["tax_fils"], line["gross_fils"]) != (tax, gross) for _, line in group):
        findings.add("financial", f"Repeat the same invoice tax and gross on each line of invoice {invoice_id}.",
                     row=number)
        return None
    lines = tuple(net for _, net in ordered)
    net = sum(lines)
    if net != tax * 20 or gross != net + tax:
        findings.add("financial", f"Invoice {invoice_id} needs exact 5% tax and gross equal to net plus tax.",
                     row=number)
        return None
    return Invoice(invoice_id, lines, tax, gross)


def assess(text, provided_mapping=None):
    findings = Findings()
    headers, rows = read_csv(text, findings)
    mapping, mapped = map_headers(headers, provided_mapping, findings)
    invoices, known_ids, preview = [], set(), []
    if mapped:
        groups, known_ids, blocked, preview = collect_lines(headers, rows, mapping, findings)
        if len(known_ids) > MAX_INVOICES:
            findings.add("schema", f"Use at most {MAX_INVOICES} invoice IDs.")
        for invoice_id, group in sorted(groups.items()):
            if invoice_id not in blocked:
                invoice = normalize_invoice(invoice_id, group, findings)
                if invoice is not None:
                    invoices.append(invoice)
    counts = findings.counts
    stats = {"rows": len(rows), "invoices": len(known_ids) if mapped else None,
             "duplicates": counts["duplicates"] if mapped else None, "missing": counts["missing"],
             "invalid": counts["invalid"] if mapped else None, "financial": counts["financial"] if mapped else None,
             "issueCount": counts.total()}
    return Assessment(headers, mapping, preview, stats, findings.issues, () if counts else tuple(invoices))


def sample_csv(count, seed):
    randomizer = random.Random(seed)
    output = StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(FIELDS)
    for invoice_id in range(101, 101 + count):
        lines = [randomizer.randrange(40, 2_000) * 20 for _ in range(randomizer.randint(1, 4))]
        net = sum(lines)
        tax = net // 20
        for line, line_net in enumerate(lines, 1):
            writer.writerow((invoice_id, line, line_net, tax, net + tax, "AED"))
    return output.getvalue()
