"""Resolve the exact scope of one expired M3 transaction using independently verified redrive output."""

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


def verify_resolution(store, retained, expired, buffered, missing, replayed, unresolved):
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
    events = [assembly_event(record) for record in buffered]
    event = assembly_event(missing)
    if (len(events) != body["event_count"] + 1 or len({item["slot"] for item in events}) != len(events)
            or {item["slot"]: item for item in events} != failure["state"]["events"]
            or event["slot"] in failure["state"]["events"] or event.get("table") != "invoice_line"
            or event["row"]["seq"] != seq or event["row"]["run_id"] != store.identity.run_id):
        raise ValueError("The retained events and missing line do not close the observed quarantine")
    redriven, = replayed
    if redriven["key"] != body["id"] or redriven["body"] != body:
        raise ValueError("The revalidated revision conflicts with the retained streaming revision")
    prefix = store.prefix(through=seq)
    evidence = prefix.records[seq - 1]
    if any(body[key] != evidence[key] for key in ("seq", "invoice_id", "revision_id", "gross", "line_nets", "tax")):
        raise ValueError("The revalidated revision disagrees with independent audit evidence")
    return {"status": "RESOLVED", "seq": seq, "stable_id": body["id"], "revision_id": body["revision_id"],
            "xid": xid, "dlq_sha256": digest(dead), "missing_event_sha256": digest(missing),
            "revalidated_sha256": digest(redriven), "audit_prefix_sha256": digest(prefix.records[:seq]),
            "replay_payload_sha256": digest(body)}
