package aegis.history;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/** Checks the established M3 transport and constructs one complete invoice revision. */
final class RevisionInput {
    static final ObjectMapper JSON = new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    private static final Set<String> LIVE = Set.of("id", "channel", "source_id", "run_id", "seq", "invoice_id",
        "revision_id", "gross", "line_nets", "tax", "currency", "occurred_at", "xid", "begin_lsn",
        "commit_lsn", "event_count");
    private static final Set<String> HEADER = Set.of("run_id", "seq", "invoice_id", "revision_id", "gross",
        "currency", "occurred_at");
    private static final Set<String> LINE = Set.of("run_id", "seq", "line", "net");
    private static final Set<String> TAX = Set.of("run_id", "seq", "tax");

    private RevisionInput() {}

    static void require(boolean condition, String reason) {
        if (!condition) {
            throw new IllegalArgumentException(reason);
        }
    }

    static long number(JsonNode field, long minimum) {
        require(field.isIntegralNumber() && field.canConvertToLong() && field.longValue() >= minimum,
                "invalid_integer");
        return field.longValue();
    }

    static void fields(JsonNode row, Set<String> expected) {
        var names = new HashSet<String>();
        row.fieldNames().forEachRemaining(names::add);
        require(row.isObject() && names.equals(expected), "unsupported_input_fields");
    }

    static String uuid(JsonNode field) {
        require(field.isTextual(), "invalid_uuid");
        String value = field.textValue();
        require(UUID.fromString(value).toString().equals(value), "invalid_uuid");
        return value;
    }

    static void header(JsonNode row) {
        number(row.path("invoice_id"), 1);
        uuid(row.path("revision_id"));
        number(row.path("gross"), 0);
        require("AED".equals(row.path("currency").textValue()), "unsupported_currency");
        require(Instant.parse(row.path("occurred_at").asText()).getNano() % 1000 == 0,
                "unsupported_timestamp_precision");
    }

    static void amounts(JsonNode revision) {
        var lines = revision.path("line_nets");
        require(lines.isArray() && !lines.isEmpty(), "missing_lines");
        long net = 0;
        for (var line : lines) {
            net = Math.addExact(net, number(line, 0));
        }
        long tax = number(revision.path("tax"), 0);
        require(net == Math.multiplyExact(tax, 20) && revision.path("gross").longValue() == Math.addExact(net, tax),
                "invalid_amounts");
    }

    static ObjectNode live(JsonNode body) {
        fields(body, LIVE);
        header(body);
        amounts(body);
        long begin = number(body.path("begin_lsn"), 1);
        require(begin < number(body.path("commit_lsn"), 1), "invalid_wal_bounds");
        require(number(body.path("xid"), 1) <= 0xffff_ffffL, "invalid_xid");
        require(number(body.path("event_count"), 1) == body.path("line_nets").size() + 2L, "invalid_event_count");
        return ((ObjectNode) body).deepCopy().put("input_kind", "live");
    }

    record BaselineRow(String slot, JsonNode row) {}

    static BaselineRow baseline(JsonNode body, String sourceId, String runId, long seq) {
        fields(body, Set.of("id", "channel", "source_id", "record"));
        var record = body.path("record");
        var value = record.path("value");
        var source = value.path("source");
        String table = source.path("table").asText();
        String sourcePrefix = "aegis_" + sourceId;
        require("r".equals(value.path("op").textValue()) && value.path("transaction").isNull()
                && "business".equals(source.path("schema").textValue())
                && sourcePrefix.equals(source.path("name").textValue())
                && Set.of("true", "last", "first", "first_in_data_collection", "last_in_data_collection")
                      .contains(source.path("snapshot").asText())
                && record.path("topic").asText().equals(sourcePrefix + ".business." + table), "invalid_baseline");
        var row = value.path("after");
        String slot = switch (table) {
            case "invoice_header" -> {
                fields(row, HEADER);
                header(row);
                yield table;
            }
            case "invoice_line" -> {
                fields(row, LINE);
                long line = number(row.path("line"), 1);
                require(line <= Integer.MAX_VALUE, "invalid_line");
                number(row.path("net"), 0);
                yield table + "/" + line;
            }
            case "invoice_tax" -> {
                fields(row, TAX);
                number(row.path("tax"), 0);
                yield table;
            }
            default -> throw new IllegalArgumentException("unknown_baseline_table");
        };
        var key = record.path("key");
        require(runId.equals(key.path("run_id").textValue()) && number(key.path("seq"), 1) == seq,
                "invalid_baseline_key");
        if (table.equals("invoice_line")) {
            require(number(key.path("line"), 1) == row.path("line").longValue(), "invalid_baseline_key");
        }
        require(body.path("id").asText().equals(sourceId + "/" + runId + "/" + seq + "/business." + slot),
                "invalid_baseline_identity");
        return new BaselineRow(slot, row);
    }

    static ObjectNode completeBaseline(ObjectNode slots, String sourceId) {
        var header = slots.path("invoice_header");
        var tax = slots.path("invoice_tax");
        require(header.isObject() && tax.isObject(), "incomplete_baseline");
        var lines = new TreeMap<Integer, Long>();
        slots.fields().forEachRemaining(slot -> {
            if (slot.getKey().startsWith("invoice_line/")) {
                var row = slot.getValue();
                lines.put(row.path("line").intValue(), row.path("net").longValue());
            }
        });
        var revision = ((ObjectNode) header).deepCopy().put("source_id", sourceId).put("input_kind", "baseline")
            .put("tax", tax.path("tax").longValue());
        var amounts = revision.putArray("line_nets");
        for (var line : lines.entrySet()) {
            require(line.getKey() == amounts.size() + 1, "incomplete_baseline_lines");
            amounts.add(line.getValue());
        }
        amounts(revision);
        return revision;
    }
}
