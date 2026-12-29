"""Offline comparison of a bounded Kafka capture to independently sealed M2 evidence."""

from collections import defaultdict

from aegis.m2.store import is_integer, json_bytes


def reconcile(store, baseline, revisions, *, baseline_cut, through, baseline_repeats=()):
    """Check every committed revision in the declared prefix, including old invoice versions."""
    if not is_integer(baseline_cut) or not is_integer(through, baseline_cut):
        raise ValueError("Invalid coverage bounds")
    evidence = store.prefix(through=through)
    identity = store.identity
    issues = []
    snapshots = defaultdict(list)
    live = {}
    seen = {}
    duplicates = 0
    # Never allow a later delivery to supply a slot missing at the freeze.
    for channel, messages, frozen in (("baseline", baseline, False), ("baseline", baseline_repeats, True),
                                      ("revisions", revisions, False)):
        for item in messages:
            if item.get("channel") != channel or item.get("source_id") != identity.source_id:
                issues.append("wrong_source_or_channel")
                continue
            if channel == "baseline":
                record = item["record"]
                value = record["value"]
                row = value["after"]
                table = value["source"]["table"]
                if value["op"] != "r" or value["transaction"] is not None:
                    issues.append("invalid_snapshot")
                    continue
                suffix = "/business." + table
                if table == "invoice_line":
                    suffix += "/" + str(row["line"])
            else:
                row = item
                suffix = ""
            seq = row.get("seq")
            if not is_integer(seq, 1) or seq > through or (seq <= baseline_cut) != (channel == "baseline"):
                issues.append(f"unexpected_sequence:{seq}")
                continue
            expected_id = f"{identity.source_id}/{identity.run_id}/{seq}{suffix}"
            if row.get("run_id") != identity.run_id or item.get("id") != expected_id:
                issues.append(f"wrong_identity:{seq}")
                continue
            image = json_bytes(row)
            if expected_id in seen:
                if seen[expected_id] != image:
                    issues.append(f"conflicting_duplicate:{seq}")
                else:
                    duplicates += 1
                continue
            if frozen:
                issues.append(f"new_row_after_baseline_fence:{expected_id}")
                continue
            seen[expected_id] = image
            if channel == "baseline":
                snapshots[seq].append((table, row))
            else:
                live[seq] = row

    matched = {"baseline": [], "live": []}
    for expected in evidence.records[:through]:
        seq = expected["seq"]
        fields = ("invoice_id", "revision_id", "gross", "line_nets", "tax")
        if seq <= baseline_cut:
            rows = snapshots[seq]
            headers = [row for table, row in rows if table == "invoice_header"]
            lines = sorted((row["line"], row["net"]) for table, row in rows if table == "invoice_line")
            taxes = [row["tax"] for table, row in rows if table == "invoice_tax"]
            if (len(headers) != 1 or len(taxes) != 1 or len(rows) != len(lines) + 2 or
                    [line for line, _ in lines] != list(range(1, len(lines) + 1))):
                issues.append(f"incomplete_snapshot:{seq}")
                continue
            actual = dict(headers[0], line_nets=[net for _, net in lines], tax=taxes[0])
            kind = "baseline"
        else:
            if seq not in live:
                issues.append(f"missing_live:{seq}")
                continue
            actual = live[seq]
            kind = "live"
        expected_image = {field: expected[field] for field in fields}
        actual_image = {field: actual.get(field) for field in fields}
        if actual.get("currency") != "AED" or json_bytes(actual_image) != json_bytes(expected_image):
            issues.append(f"contents:{seq}")
        else:
            matched[kind].append(seq)
    return {"matched": matched, "issues": issues, "exact_duplicates": duplicates, "through": through}
