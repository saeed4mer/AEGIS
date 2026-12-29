"""Resolve the exact scope of one expired M3 transaction using independently verified redrive output."""

from collections import defaultdict

from aegis.m2.store import is_integer, json_bytes
from aegis.history_coverage import m3_affected
from aegis.recovery import digest
from aegis.replay_plan import live_rows


def assembly_event(record):
    value = record["value"]
    if "status" in value:
        status = value["status"]
        event = {"slot": status, "lsn": int(value["id"].split(":")[1]), "time": value["ts_ms"]}
        if status == "END":
            event["count"] = value["event_count"]
        return event
    row, source, tx = value["after"], value["source"], value["transaction"]
    table = source["table"]
    row_id = f"{row['run_id']}/{row['seq']}/business.{table}"
    if table == "invoice_line":
        row_id += f"/{row['line']}"
    return {"slot": str(tx["total_order"]), "lsn": source["lsn"], "time": source["ts_ms"],
            "collectionOrder": tx["data_collection_order"], "rowId": row_id, "table": table, "row": row}


def validate_transaction(records, body):
    """Check the complete ordered Debezium transaction, independent of delivery order."""
    prefix = "aegis_" + body["source_id"]
    xid, count = body["xid"], body["event_count"]
    key = {field: body[field] for field in ("run_id", "seq")}
    header = {field: body[field] for field in ("invoice_id", "revision_id", "currency", "gross", "occurred_at")}
    rows = [("invoice_header", key, {**key, **header})]
    for line, net in enumerate(body["line_nets"], 1):
        line_key = {**key, "line": line}
        rows.append(("invoice_line", line_key, {**line_key, "net": net}))
    rows.append(("invoice_tax", key, {**key, "tax": body["tax"]}))
    slots = {assembly_event(record)["slot"]: record for record in records}
    if set(slots) != {"BEGIN", "END", *map(str, range(1, count + 1))} or len(records) != len(slots):
        raise ValueError("Transaction slots are missing or duplicated")
    stamp = slots["BEGIN"]["value"]["ts_ms"]
    for status, lsn in (("BEGIN", body["begin_lsn"]), ("END", body["commit_lsn"])):
        record = slots[status]
        value = record["value"]
        token = f"{xid}:{lsn}"
        if (record["topic"] != prefix + ".transaction" or record["key"] != {"id": token}
                or value["id"] != token or value["ts_ms"] != stamp or not is_integer(stamp, 1)):
            raise ValueError("Transaction boundary mismatch")
    end = slots["END"]["value"]
    counts = [{"data_collection": "business." + name, "event_count": size} for name, size in
              (("invoice_header", 1), ("invoice_line", count - 2), ("invoice_tax", 1))]
    if (end["event_count"] != count or sorted(end["data_collections"], key=lambda c: c["data_collection"]) != counts
            or slots["BEGIN"]["value"]["event_count"] is not None
            or slots["BEGIN"]["value"]["data_collections"] is not None):
        raise ValueError("Transaction collection counts disagree")
    previous = body["begin_lsn"] - 1
    for order, (table, row_key, expected) in enumerate(rows, 1):
        record = slots[str(order)]
        value = record["value"]
        source = value["source"]
        lsn = source["lsn"]
        tx = {"id": f"{xid}:{lsn}", "total_order": order, "data_collection_order": row_key.get("line", 1)}
        if (record["topic"] != f"{prefix}.business.{table}" or source["name"] != prefix
                or source["db"] != "aegis_m2" or source["connector"] != "postgresql"
                or source["schema"] != "business" or source["table"] != table
                or value["op"] != "c" or value["before"] is not None or source["snapshot"] != "false"
                or source["txId"] != xid or source["ts_ms"] != stamp or not is_integer(lsn, previous + 1)
                or lsn >= body["commit_lsn"] or json_bytes(value["transaction"]) != json_bytes(tx)
                or json_bytes(record["key"]) != json_bytes(row_key) or json_bytes(value["after"]) != json_bytes(expected)):
            raise ValueError(f"Wrong source, token, order, key or contents at transaction slot {order}")
        previous = lsn


def validate_deliveries(records, captured):
    # This drill sends the same transaction twice. Kafka offsets are local to each topic.
    expected = defaultdict(list)
    for record in records:
        expected[record["topic"]].append((json_bytes(record["key"]).decode(), record["value"]))
    actual = defaultdict(list)
    for entry in captured:
        deliveries = actual[entry["topic"]]
        if entry["partition"] != 0 or entry["offset"] != len(deliveries):
            raise ValueError("Missing or out-of-order isolated Kafka input")
        deliveries.append((entry["key"], entry["body"]))
    if json_bytes(actual) != json_bytes({topic: items * 2 for topic, items in expected.items()}):
        raise ValueError("Worker input differs from the claimed redrive")


def verify_resolution(store, retained, expired, buffered, missing, replayed, unresolved, *,
                      isolated_input=None, original_input=None):
    """Accept only the targeted missing-event repair and keep all other conflicts blocking."""
    body = retained["body"]
    live_rows(body, store.identity)
    seq, xid = body["seq"], body["xid"]
    if (len(expired) != 1 or unresolved or not missing or len(replayed) != 1):
        raise ValueError("Unresolved, ambiguous or incomplete DLQ redrive")
    dead, = expired
    failure = dead["body"]
    if (dead["key"] != failure["id"] or failure["id"] != f"{store.identity.source_id}/expired/{xid}"
            or failure["channel"] != "dlq" or failure["reason"] != "incomplete" or failure["xid"] != xid
            or failure["state"]["terminal"] != "expired" or m3_affected(failure, store.identity) != [seq]):
        raise ValueError("DLQ record cannot be scoped to this expired revision")
    records = [*buffered, missing]
    if not isolated_input or not original_input:
        raise ValueError("Missing original or captured worker input")
    if (sum(json_bytes(item) == json_bytes(missing) for item in original_input) != 1
            or json_bytes([item for item in original_input if item != missing]) != json_bytes(buffered)):
        raise ValueError("Redrive events differ from original transaction")
    validate_transaction(records, body)
    validate_deliveries(records, isolated_input)
    events = [assembly_event(record) for record in buffered]
    event = assembly_event(missing)
    if (len(events) != body["event_count"] + 1 or len({item["slot"] for item in events}) != len(events)
            or json_bytes({item["slot"]: item for item in events}) != json_bytes(failure["state"]["events"])
            or event["slot"] in failure["state"]["events"] or event.get("table") != "invoice_line"
            or event["row"]["seq"] != seq or event["row"]["run_id"] != store.identity.run_id):
        raise ValueError("The retained events and missing line do not close the observed quarantine")
    redriven, = replayed
    if (redriven["key"] != body["id"] or json_bytes(redriven["body"]) != json_bytes(body)
            or redriven["topic"] != f"aegis_{body['source_id']}.revisions"
            or redriven["partition"] != 0 or redriven["offset"] != 0):
        raise ValueError("The revalidated revision conflicts with the retained streaming revision")
    prefix = store.prefix(through=seq)
    evidence = prefix.records[seq - 1]
    if any(body[key] != evidence[key] for key in ("seq", "invoice_id", "revision_id", "gross", "line_nets", "tax")):
        raise ValueError("The revalidated revision disagrees with independent audit evidence")
    return {"status": "RESOLVED", "seq": seq, "stable_id": body["id"], "revision_id": body["revision_id"],
            "original_input_sha256": digest(original_input), "isolated_input_sha256": digest(isolated_input),
            "retained_revision_sha256": digest(retained), "xid": xid, "dlq_sha256": digest(dead),
            "missing_event_sha256": digest(missing),
            "revalidated_sha256": digest(redriven), "audit_prefix_sha256": digest(prefix.records[:seq]),
            "replay_payload_sha256": digest(body)}
