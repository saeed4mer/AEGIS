"""Validate the bounded Kafka capture and conservatively scope unresolved records."""

from collections import defaultdict

from aegis.m2.store import is_integer, json_bytes
from aegis.m3 import reconcile
from aegis.reporting import Finding

CHANNELS = ("baseline", "revisions", "dlq", "quarantine")
WRITER_INPUTS = ("baseline", "revisions")


def scoped_seq(body, channel, identity):
    if not isinstance(body, dict) or body.get("channel") != channel or body.get("source_id") != identity.source_id:
        return None
    try:
        row = body["record"]["value"]["after"] if channel == "baseline" else body
        seq = row["seq"]
        if not is_integer(seq, 1) or row["run_id"] != identity.run_id:
            return None
        stable = f"{identity.source_id}/{identity.run_id}/{seq}"
        if channel == "baseline":
            record = body["record"]
            source = record["value"]["source"]
            prefix = f"aegis_{identity.source_id}"
            table = source["table"]
            key = {"seq": seq, "run_id": identity.run_id}
            if (table not in ("invoice_header", "invoice_line", "invoice_tax")
                    or source["name"] != prefix or source["schema"] != "business"
                    or record["topic"] != f"{prefix}.business.{table}"):
                return None
            stable += f"/business.{table}"
            if table == "invoice_line":
                if not is_integer(row["line"], 1):
                    return None
                key["line"] = row["line"]
                stable += f"/{row['line']}"
            if json_bytes(record["key"]) != json_bytes(key):
                return None
        if body["id"] == stable:
            return seq
    except (KeyError, TypeError, AttributeError):
        pass
    return None


def m3_affected(body, identity):
    source = f"aegis_{identity.source_id}"
    found = set()
    record = body.get("record") or {}
    value = record.get("value") or {}
    key = record.get("key") or {}
    row = value.get("after") or {}
    metadata = value.get("source") or {}
    if (record.get("topic") in {f"{source}.business.{name}" for name in ("invoice_header", "invoice_line", "invoice_tax")}
            and metadata.get("name") == source and key.get("run_id") == row.get("run_id") == identity.run_id
            and type(key.get("seq")) is int and is_integer(row.get("seq"), 1) and key["seq"] == row["seq"]):
        found.add(row["seq"])
    events = (body.get("state") or {}).get("events", {})
    for event in events.values():
        row = event.get("row") or {}
        seq = row.get("seq")
        if (row.get("run_id") == identity.run_id and is_integer(seq, 1)
                and str(event.get("rowId", "")).startswith(f"{identity.run_id}/{seq}/business.")):
            found.add(seq)
    return sorted(found)


def examine(capture, store, cut):
    """Return separate boundary, input-evidence and unresolved-conflict findings."""
    identity = store.identity
    boundary, conflicts, transport = [], [], []
    inputs = defaultdict(list)
    try:
        schema = capture["schema_version"]
        baseline_cut = capture["baseline_cut"]
        baseline_end = capture["baseline_end"]
        input_through = capture["input_through"]
        if (type(schema) is not int or schema != 1 or capture["source_id"] != identity.source_id
                or capture["run_id"] != identity.run_id or not is_integer(input_through, cut)
                or not is_integer(baseline_cut) or baseline_cut > input_through or not is_integer(baseline_end)
                or (baseline_cut == 0) != (baseline_end == 0) or capture["input_closed"] is not True
                or not isinstance(capture["topic_prefix"], str) or not capture["topic_prefix"]
                or capture["group"] != capture["topic_prefix"] + ".history"):
            raise ValueError("Invalid identity or incomplete input boundary")
        if set(capture["channels"]) != set(CHANNELS):
            raise ValueError("Expected all four Kafka channels")

        for channel in CHANNELS:
            window = capture["channels"][channel]
            topic = f"{capture['topic_prefix']}.{channel}"
            high = window["end"]
            entries = window["records"]
            if (window["topic"] != topic or window["partition"] != 0 or window["start"] != 0
                    or not is_integer(high) or high != len(entries)
                    or (channel == "baseline" and high < baseline_end)):
                raise ValueError(f"Missing or truncated Kafka range for {topic}")
            committed = window.get("checkpoint_offset")
            if channel in WRITER_INPUTS and (not is_integer(committed) or committed > high):
                raise ValueError(f"Missing or invalid Flink group offset for {topic}")
            for offset, entry in enumerate(entries):
                if entry["offset"] != offset:
                    raise ValueError(f"Gap in Kafka offsets for {topic}")
                body = entry["body"]
                if channel in WRITER_INPUTS:
                    seq = scoped_seq(body, channel, identity)
                    if seq is None or entry["key"] != body["id"]:
                        boundary.append(Finding("uncertain_input_identity", details={"topic": topic, "offset": offset}))
                        continue
                    if seq <= cut:
                        if offset >= committed:
                            boundary.append(Finding("input_not_checkpointed", details={
                                "topic": topic, "offset": offset, "seq": seq, "group_offset": committed,
                            }))
                        if channel == "baseline" and offset >= baseline_end:
                            inputs["baseline_repeats"].append(body)
                        else:
                            inputs[channel].append(body)
                    continue
                details = {"topic": topic, "offset": offset, "affected_sequences": [], "reason": None}
                if (isinstance(body, dict) and body.get("id") == entry["key"] and body.get("channel") == channel
                        and isinstance(body.get("reason"), str)):
                    details["reason"] = body["reason"]
                    if channel == "dlq":
                        details["affected_sequences"] = m3_affected(body, identity)
                    elif body.get("source_id") == identity.source_id and body.get("run_id") == identity.run_id:
                        seq = body.get("affected_seq")
                        if is_integer(seq, 1):
                            details["affected_sequences"] = [seq]
                if not details["affected_sequences"]:
                    conflicts.append(Finding("unresolved_conflict_uncertain_scope", details=details))
                elif min(details["affected_sequences"]) <= cut:
                    conflicts.append(Finding("unresolved_conflict", details=details))

        comparison = reconcile(store, inputs["baseline"], inputs["revisions"],
                               baseline_cut=min(baseline_cut, cut), through=cut,
                               baseline_repeats=inputs["baseline_repeats"])
        transport.extend(Finding("kafka_revision_disagreement", details={"issue": issue})
                         for issue in comparison["issues"])
    except (KeyError, TypeError, ValueError, AttributeError) as defect:
        boundary.append(Finding("input_boundary_unverifiable", details={"error": str(defect)}))
    return boundary, transport, conflicts
