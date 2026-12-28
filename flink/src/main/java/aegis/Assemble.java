package aegis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.DateTimeException;
import java.util.ArrayList;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import static aegis.Contract.*;
import static aegis.RevisionJob.JSON;

/** One source per lab. Keep a terminal XID history to fail closed on reuse. */
public final class Assemble extends KeyedProcessFunction<String, String, String>
        implements CheckpointedFunction, CheckpointListener {
    private final String prefix;
    private final String sourceId;
    private final long timeout;
    private transient MapState<Long, String> transactions;
    private transient MapState<Long, Long> deadlines;
    private transient MapState<String, String> identities;
    private transient Counter late;
    private transient Counter duplicates;
    private transient boolean restored;

    Assemble(String prefix, long timeout) {
        this.prefix = prefix;
        this.sourceId = prefix.substring("aegis_".length());
        this.timeout = timeout;
    }

    @Override
    public void open(OpenContext context) {
        var runtime = getRuntimeContext();
        transactions = runtime.getMapState(new MapStateDescriptor<>("transactions", Types.LONG, Types.STRING));
        deadlines = runtime.getMapState(new MapStateDescriptor<>("deadlines", Types.LONG, Types.LONG));
        identities = runtime.getMapState(new MapStateDescriptor<>("identities", Types.STRING, Types.STRING));
        late = runtime.getMetricGroup().counter("lateInputs");
        duplicates = runtime.getMetricGroup().counter("exactDuplicates");
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        restored = context.isRestored();
        System.out.println("RESTORED " + restored);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        System.out.println("SNAPSHOT " + context.getCheckpointId());
    }

    @Override
    public void notifyCheckpointComplete(long id) {
        System.out.println("COMPLETE " + id);
    }

    private void emit(Collector<String> out, String channel, String id, ObjectNode body) {
        body.put("channel", channel).put("id", sourceId + "/" + id);
        out.collect(body.toString());
    }

    private void reject(Collector<String> out, String reason, JsonNode record, ObjectNode state) {
        ObjectNode failure = JSON.createObjectNode().put("reason", reason);
        failure.set("record", record);
        failure.set("state", state);
        emit(out, "dlq", record.path("input").asText() + "/" + record.path("partition").asText()
             + "/" + record.path("offset").asText(), failure);
    }

    private void snapshot(JsonNode record, Collector<String> out) throws Exception {
        JsonNode value = record.path("value");
        require(value.path("transaction").isNull() &&
                SNAPSHOT.contains(value.path("source").path("snapshot").asText()), "invalid_snapshot");
        String id = rowIdentity(record, prefix);
        String previous = identities.get("snapshot/" + id);
        String image = value.path("after").toString();
        if (previous != null) {
            require(JSON.readTree(previous).equals(value.path("after")), "snapshot_conflict");
            duplicates.inc();
            return;
        }
        identities.put("snapshot/" + id, image);
        ObjectNode baseline = JSON.createObjectNode().put("source_id", sourceId);
        baseline.set("record", record);
        emit(out, "baseline", id, baseline);
    }

    @Override
    public void processElement(String input, Context ctx, Collector<String> out) throws Exception {
        JsonNode record = JSON.readTree(input);
        JsonNode value = record.path("value");
        if (ctx.timestamp() <= ctx.timerService().currentWatermark()) {
            late.inc();
            System.out.println("LATE " + record.path("offset"));
        }
        Token token;
        try {
            if ("r".equals(value.path("op").asText())) {
                snapshot(record, out);
                return;
            }
            boolean boundary = record.path("topic").asText().equals(prefix + ".transaction");
            token = Token.parse(boundary ? value.path("id") : value.path("transaction").path("id"));
        } catch (IllegalArgumentException error) {
            reject(out, error.getMessage(), record, null);
            return;
        }

        long xid = token.xid();
        String stored = transactions.get(xid);
        ObjectNode state = stored == null ? JSON.createObjectNode() : (ObjectNode) JSON.readTree(stored);
        ObjectNode events = state.withObject("/events");
        if (restored) {
            System.out.println("RESUME " + record.path("input").asText() + " " + record.path("offset")
                               + " xid=" + xid + " buffered=" + events.size());
            restored = false;
        }
        try {
            ObjectNode event = event(record, token, prefix);
            String slot = event.get("slot").asText();
            if (events.has(slot) && events.get(slot).equals(JSON.readTree(event.toString()))) {
                duplicates.inc();
                System.out.println("DUPLICATE " + xid + " " + slot);
                return;
            }
            require(!state.has("terminal"), "late_or_reused_xid");
            require(!events.has(slot), "conflicting_slot");
            for (JsonNode seen : events) {
                if (event.has("rowId") && seen.has("rowId")) {
                    require(!event.get("rowId").equals(seen.get("rowId")), "conflicting_row");
                }
            }
            events.set(slot, event);
            ObjectNode revision = complete(events, sourceId, xid);
            if (revision != null) {
                String run = revision.get("run_id").asText();
                String id = run + "/" + revision.get("seq");
                String revisionKey = run + "/revision/" + revision.get("revision_id").asText();
                require(!identities.contains(id) && !identities.contains(revisionKey), "business_conflict");
                identities.put(id, Long.toString(xid));
                identities.put(revisionKey, id);
                state.put("terminal", "emitted");
                deadlines.remove(xid);
                emit(out, "revisions", id, revision);
            } else if (stored == null) {
                long due = ctx.timerService().currentProcessingTime() + timeout;
                deadlines.put(xid, due);
                ctx.timerService().registerProcessingTimeTimer(due);
            }
        } catch (IllegalArgumentException | ArithmeticException | DateTimeException error) {
            if (!state.has("terminal")) {
                state.put("terminal", "quarantined");
            }
            deadlines.remove(xid);
            reject(out, error.getMessage(), record, state);
        }
        transactions.put(xid, state.toString());
        System.out.println("INPUT " + record.path("input").asText() + " " + record.path("offset")
                           + " xid=" + xid + " stored=" + events.size());
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        var expired = new ArrayList<Long>();
        for (var item : deadlines.entries()) {
            if (item.getValue() <= timestamp) {
                expired.add(item.getKey());
            }
        }
        for (long xid : expired) {
            ObjectNode state = (ObjectNode) JSON.readTree(transactions.get(xid));
            state.put("terminal", "expired");
            transactions.put(xid, state.toString());
            deadlines.remove(xid);
            ObjectNode failure = JSON.createObjectNode().put("xid", xid).put("reason", "incomplete");
            failure.set("state", state);
            emit(out, "dlq", "expired/" + xid, failure);
        }
    }
}
