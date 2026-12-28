package aegis.history;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.DateTimeException;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import static aegis.history.RevisionInput.JSON;
import static aegis.history.RevisionInput.number;
import static aegis.history.RevisionInput.require;

/** A bounded, single-run writer keeps committed identities and pending revisions in checkpointed state. */
final class HistoryAssembly extends KeyedProcessFunction<String, String, String>
        implements CheckpointedFunction, CheckpointListener {
    static final OutputTag<String> REJECTED = new OutputTag<>("history-quarantine", Types.STRING);
    private final String sourceId;
    private final String runId;
    private final long baselineCut;
    private final long baselineEnd;

    private transient MapState<Long, String> baseline;
    private transient MapState<Long, String> seen;
    private transient MapState<Long, String> pending;
    private transient MapState<String, Long> revisionIds;
    private transient ValueState<Long> next;
    private transient ValueState<Boolean> sealed;

    HistoryAssembly(String sourceId, String runId, long baselineCut, long baselineEnd) {
        require(baselineCut >= 0 && baselineEnd >= 0 && (baselineCut == 0) == (baselineEnd == 0),
                "invalid_baseline_boundary");
        this.sourceId = sourceId;
        this.runId = runId;
        this.baselineCut = baselineCut;
        this.baselineEnd = baselineEnd;
    }

    @Override
    public void open(OpenContext ignored) {
        var runtime = getRuntimeContext();
        baseline = runtime.getMapState(new MapStateDescriptor<>("baseline-rows", Types.LONG, Types.STRING));
        seen = runtime.getMapState(new MapStateDescriptor<>("seen-revisions", Types.LONG, Types.STRING));
        pending = runtime.getMapState(new MapStateDescriptor<>("pending-revisions", Types.LONG, Types.STRING));
        revisionIds = runtime.getMapState(new MapStateDescriptor<>("revision-identities", Types.STRING, Types.LONG));
        next = runtime.getState(new ValueStateDescriptor<>("next-source-sequence", Types.LONG));
        sealed = runtime.getState(new ValueStateDescriptor<>("sealed-baseline", Types.BOOLEAN));
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        System.out.println("RESTORED " + context.isRestored());
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        System.out.println("SNAPSHOT " + context.getCheckpointId());
    }

    @Override
    public void notifyCheckpointComplete(long id) {
        System.out.println("COMPLETE " + id);
    }

    @Override
    public void processElement(String input, Context ctx, Collector<String> out) throws Exception {
        var record = JSON.readTree(input);
        boolean initial = record.path("topic").asText().endsWith(".baseline");
        var body = record.path("body");
        long offset = record.path("offset").longValue();
        Long seq = null;
        try {
            require(record.path("partition").intValue() == 0, "unexpected_partition");
            seq = scopedSequence(record, body, initial);
            if (initial) {
                receiveBaseline(record, body, seq, ctx);
            } else {
                require(seq > baselineCut, "live_overlaps_baseline");
                accept(RevisionInput.live(body), seq, record, ctx);
            }
        } catch (IllegalArgumentException | ArithmeticException | DateTimeException defect) {
            reject(ctx, record, seq, defect.getMessage());
        }

        if (initial && record.path("partition").intValue() == 0 && offset + 1 == baselineEnd) {
            seal(record, ctx);
        }
        if (baselineCut == 0 || Boolean.TRUE.equals(sealed.value())) {
            emitInOrder(out);
        }
        System.out.printf("INPUT %s %d seq=%s%n", record.path("topic").asText(), offset, seq);
    }

    private Long scopedSequence(JsonNode record, JsonNode body, boolean initial) {
        var row = initial ? body.path("record").path("value").path("after") : body;
        long seq = number(row.path("seq"), 1);
        String identity = sourceId + "/" + runId + "/" + seq;
        String key = record.path("key").asText();
        require(sourceId.equals(body.path("source_id").textValue()) && runId.equals(row.path("run_id").textValue())
                && key.equals(body.path("id").textValue())
                && (initial ? key.startsWith(identity + "/business.") : key.equals(identity)), "uncertain_input_scope");
        return seq;
    }

    private void receiveBaseline(JsonNode record, JsonNode body, long seq, Context ctx) throws Exception {
        require("baseline".equals(body.path("channel").textValue()) && seq <= baselineCut, "outside_baseline");
        var row = RevisionInput.baseline(body, sourceId, runId, seq);
        String saved = baseline.get(seq);
        var slots = saved == null ? JSON.createObjectNode() : (ObjectNode) JSON.readTree(saved);
        if (slots.has(row.slot())) {
            require(slots.get(row.slot()).equals(row.row()), "baseline_conflict");
            duplicate(seq, "baseline");
        } else if (record.path("offset").longValue() >= baselineEnd) {
            reject(ctx, record, seq, "new_row_after_baseline_fence");
        } else {
            slots.set(row.slot(), row.row());
            baseline.put(seq, slots.toString());
        }
    }

    private void seal(JsonNode record, Context ctx) throws Exception {
        for (long seq = 1; seq <= baselineCut; seq++) {
            try {
                var saved = baseline.get(seq);
                require(saved != null, "missing_baseline_revision");
                accept(RevisionInput.completeBaseline((ObjectNode) JSON.readTree(saved), sourceId), seq, record, ctx);
            } catch (IllegalArgumentException | ArithmeticException defect) {
                reject(ctx, record, seq, defect.getMessage());
            }
            if (seq == baselineCut) {
                break;
            }
        }
        sealed.update(true);
        System.out.println("BASELINE SEALED " + baselineEnd + " CUT " + baselineCut);
    }

    private void accept(ObjectNode revision, long seq, JsonNode record, Context ctx) throws Exception {
        require(!revision.has("channel") || "revisions".equals(revision.path("channel").textValue()), "wrong_channel");
        String existing = seen.get(seq);
        if (existing != null) {
            require(JSON.readTree(existing).equals(revision), "revision_conflict");
            duplicate(seq, "live");
            return;
        }
        String revisionId = revision.path("revision_id").textValue();
        Long previousSeq = revisionIds.get(revisionId);
        if (previousSeq != null && previousSeq != seq) {
            reject(ctx, record, Math.min(previousSeq, seq), "revision_uuid_reuse");
            return;
        }
        revisionIds.put(revisionId, seq);
        seen.put(seq, revision.toString());
        pending.put(seq, revision.toString());
    }

    private void emitInOrder(Collector<String> out) throws Exception {
        Long sequence = next.value();
        long seq = sequence == null ? 1 : sequence;
        while (seq > 0) {
            String revision = pending.get(seq);
            if (revision == null) {
                return;
            }
            out.collect(revision);
            pending.remove(seq);
            System.out.println("EMIT " + seq);
            seq = seq == Long.MAX_VALUE ? 0 : seq + 1;
            next.update(seq);
        }
    }

    private static void duplicate(long seq, String channel) {
        System.out.println("DUPLICATE " + channel + " " + seq);
    }

    private void reject(Context ctx, JsonNode record, Long seq, String reason) {
        var failure = JSON.createObjectNode().put("channel", "quarantine").put("source_id", sourceId)
            .put("run_id", runId).put("reason", reason)
            .put("id", record.path("topic").asText() + "/" + record.path("partition").asText() + "/"
                 + record.path("offset").asText() + "/" + (seq == null ? "unknown" : seq) + "/" + reason);
        if (seq == null) {
            failure.putNull("affected_seq");
        } else {
            failure.put("affected_seq", seq);
        }
        failure.set("input", record);
        ctx.output(REJECTED, failure.toString());
        System.out.println("QUARANTINE " + reason + " " + seq);
    }
}
