package aegis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.UUID;

import static aegis.RevisionJob.JSON;

final class Contract {
    static final String HEADER = "business.invoice_header";
    static final String LINE = "business.invoice_line";
    static final String TAX = "business.invoice_tax";
    static final Set<String> SNAPSHOT = Set.of("first", "first_in_data_collection", "true",
                                                "last_in_data_collection", "last");

    static void require(boolean valid, String reason) {
        if (!valid) {
            throw new IllegalArgumentException(reason);
        }
    }

    static long number(JsonNode node, String name, long min) {
        JsonNode value = node.path(name);
        require(value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= min,
                "invalid_" + name);
        return value.longValue();
    }

    static String uuid(JsonNode row, String field) {
        String id = row.path(field).asText();
        require(UUID.fromString(id).toString().equals(id), "invalid_" + field);
        return id;
    }

    record Token(long xid, long lsn) {
        static Token parse(JsonNode id) {
            String[] parts = id.asText().split(":", -1);
            require(parts.length == 2, "invalid_token");
            long xid = Long.parseLong(parts[0]);
            long lsn = Long.parseLong(parts[1]);
            require(xid > 0 && xid <= 0xffffffffL && lsn > 0 && id.asText().equals(xid + ":" + lsn),
                    "invalid_token");
            return new Token(xid, lsn);
        }
    }

    static String rowIdentity(JsonNode record, String prefix) {
        JsonNode value = record.path("value");
        JsonNode source = value.path("source");
        JsonNode row = value.path("after");
        String collection = source.path("schema").asText() + "." + source.path("table").asText();
        require(prefix.equals(source.path("name").asText()) && "postgresql".equals(source.path("connector").asText())
                && "aegis_m2".equals(source.path("db").asText())
                && Set.of(HEADER, LINE, TAX).contains(collection)
                && record.path("topic").asText().equals(prefix + "." + collection), "wrong_source");
        require(value.path("before").isNull(), "unexpected_before");
        String run = uuid(row, "run_id");
        long seq = number(row, "seq", 1);
        ObjectNode key = JSON.createObjectNode().put("run_id", run).put("seq", seq);
        String id = run + "/" + seq + "/" + collection;
        if (LINE.equals(collection)) {
            long line = number(row, "line", 1);
            key.put("line", line);
            id += "/" + line;
        }
        require(keyMatches(record.path("key"), key), "wrong_key");
        return id;
    }

    // Jackson decodes small JSON integers as IntNodes even for PostgreSQL bigint keys.
    private static boolean keyMatches(JsonNode actual, JsonNode expected) {
        if (!actual.isObject() || actual.size() != expected.size()) {
            return false;
        }
        for (var field : expected.properties()) {
            if (!actual.path(field.getKey()).toString().equals(field.getValue().toString())) {
                return false;
            }
        }
        return true;
    }

    static ObjectNode event(JsonNode record, Token token, String prefix) {
        JsonNode value = record.path("value");
        ObjectNode event = JSON.createObjectNode().put("lsn", token.lsn());
        if (record.path("topic").asText().equals(prefix + ".transaction")) {
            String status = value.path("status").asText();
            require(Set.of("BEGIN", "END").contains(status), "invalid_boundary");
            require(record.path("key").equals(JSON.createObjectNode().set("id", value.path("id"))),
                    "invalid_boundary_key");
            event.put("slot", status).put("time", number(value, "ts_ms", 1));
            if ("BEGIN".equals(status)) {
                require(value.path("event_count").isNull() && value.path("data_collections").isNull(),
                        "unexpected_begin_counts");
            } else {
                long count = number(value, "event_count", 3);
                Map<String, Long> counts = new HashMap<>();
                require(value.path("data_collections").isArray(), "invalid_counts");
                for (JsonNode item : value.path("data_collections")) {
                    require(counts.put(item.path("data_collection").asText(), number(item, "event_count", 1)) == null,
                            "duplicate_collection");
                }
                require(counts.equals(Map.of(HEADER, 1L, LINE, count - 2, TAX, 1L)), "invalid_counts");
                event.put("count", count);
            }
        } else {
            String id = rowIdentity(record, prefix);
            JsonNode source = value.path("source");
            JsonNode tx = value.path("transaction");
            require("c".equals(value.path("op").asText()) && "false".equals(source.path("snapshot").asText()),
                    "unexpected_operation");
            require(number(source, "txId", 1) == token.xid() && number(source, "lsn", 1) == token.lsn(),
                    "token_mismatch");
            event.put("slot", Long.toString(number(tx, "total_order", 1)))
                 .put("collectionOrder", number(tx, "data_collection_order", 1))
                 .put("time", number(source, "ts_ms", 1)).put("rowId", id)
                 .put("table", source.path("table").asText()).set("row", value.path("after"));
        }
        return event;
    }

    static ObjectNode complete(ObjectNode events, String sourceId, long xid) {
        JsonNode begin = events.path("BEGIN");
        JsonNode end = events.path("END");
        long count = end.path("count").asLong();
        if (!end.isMissingNode()) {
            long rows = events.size() - 1L - (events.has("BEGIN") ? 1 : 0);
            require(rows <= count, "excess_rows");
            if (rows < count) {
                return null;
            }
        }
        if (begin.isMissingNode() || end.isMissingNode()) {
            return null;
        }
        long start = begin.get("lsn").asLong();
        long finish = end.get("lsn").asLong();
        long time = begin.get("time").asLong();
        require(start < finish && end.get("time").asLong() == time, "ambiguous_boundaries");
        ObjectNode output = JSON.createObjectNode().put("source_id", sourceId).put("xid", xid)
            .put("begin_lsn", start).put("commit_lsn", finish).put("event_count", count);
        var lines = output.putArray("line_nets");
        long net = 0;
        long previous = start - 1;
        for (long order = 1; order <= count; order++) {
            JsonNode event = events.path(Long.toString(order));
            require(event.isObject(), "order_gap");
            long lsn = event.get("lsn").asLong();
            require(lsn > previous && lsn < finish && event.get("time").asLong() == time,
                    "ambiguous_membership");
            previous = lsn;
            JsonNode row = event.get("row");
            String table = event.get("table").asText();
            long collectionOrder = event.get("collectionOrder").asLong();
            if (order == 1) {
                require("invoice_header".equals(table) && collectionOrder == 1, "invalid_header_order");
                require("AED".equals(row.path("currency").asText()), "wrong_currency");
                Instant.parse(row.path("occurred_at").asText());
                output.put("run_id", uuid(row, "run_id")).put("seq", number(row, "seq", 1))
                      .put("invoice_id", number(row, "invoice_id", 1)).put("revision_id", uuid(row, "revision_id"))
                      .put("gross", number(row, "gross", 0)).put("currency", "AED")
                      .put("occurred_at", row.get("occurred_at").asText());
            } else if (order == count) {
                require("invoice_tax".equals(table) && collectionOrder == 1, "invalid_tax_order");
                output.put("tax", number(row, "tax", 0));
            } else {
                require("invoice_line".equals(table) && collectionOrder == order - 1 &&
                        number(row, "line", 1) == collectionOrder, "invalid_line_order");
                long amount = number(row, "net", 0);
                lines.add(amount);
                net = Math.addExact(net, amount);
            }
            require(row.get("run_id").equals(output.get("run_id")) &&
                    row.get("seq").asLong() == output.get("seq").asLong(), "mixed_revision");
        }
        long tax = output.get("tax").asLong();
        require(Math.multiplyExact(tax, 20) == net && Math.addExact(net, tax) == output.get("gross").asLong(),
                "invalid_amounts");
        return output;
    }
}
