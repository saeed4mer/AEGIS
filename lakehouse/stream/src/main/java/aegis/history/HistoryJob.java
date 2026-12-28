package aegis.history;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.runtime.client.JobCancellationException;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ExceptionUtils;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import static aegis.history.RevisionInput.JSON;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class HistoryJob {
    enum HistoryTable {
        HEADER("invoice_header_history", 10), LINE("invoice_line_history", 9), TAX("invoice_tax_history", 8);

        final String name;
        final int width;

        HistoryTable(String name, int width) {
            this.name = name;
            this.width = width;
        }
    }

    private HistoryJob() {}

    private static final class Input implements KafkaRecordDeserializationSchema<String> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> message, Collector<String> out) throws IOException {
            var record = JSON.createObjectNode().put("topic", message.topic()).put("partition", message.partition())
                .put("offset", message.offset());
            if (message.key() != null) {
                record.put("key", new String(message.key(), UTF_8));
            }
            if (message.value() != null) {
                try {
                    record.set("body", JSON.readTree(message.value()));
                } catch (JsonProcessingException invalid) {
                    record.put("undecodable_value", message.value());
                }
            }
            out.collect(record.toString());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }

    public static void main(String[] args) throws Exception {
        var spec = JSON.readTree(Path.of(args[0]).toFile());
        String topicPrefix = spec.get("topic_prefix").asText();
        String group = spec.get("group").asText();
        String brokers = spec.get("brokers").asText();
        String sourceId = RevisionInput.uuid(spec.path("source_id"));
        String runId = RevisionInput.uuid(spec.path("run_id"));
        var config = new Configuration();
        config.setString("execution.checkpointing.dir", Path.of(spec.get("checkpoints").asText()).toUri().toString());
        config.setString("execution.checkpointing.storage", "filesystem");
        config.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        config.setString("execution.checkpointing.num-retained", "8");
        config.setString("execution.checkpointing.min-pause", "500ms");
        config.setString("restart-strategy.type", "none");
        config.setString("taskmanager.memory.network.min", "48m");
        config.setString("taskmanager.memory.network.max", "48m");
        config.setString("taskmanager.memory.managed.size", "32m");
        config.setString("rest.bind-address", "127.0.0.1");
        config.setString("rest.bind-port", "0");
        if (args.length > 1) {
            config.setString("execution.state-recovery.path", Path.of(args[1]).toUri().toString());
        }
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.enableCheckpointing(2000);
        env.disableOperatorChaining();
        var kafka = KafkaSource.<String>builder().setBootstrapServers(brokers)
            .setPartitions(Set.of(new TopicPartition(topicPrefix + ".baseline", 0),
                                  new TopicPartition(topicPrefix + ".revisions", 0)))
            .setGroupId(group).setStartingOffsets(OffsetsInitializer.earliest())
            .setProperty("enable.auto.commit", "false").setProperty("commit.offsets.on.checkpoint", "true")
            .setDeserializer(new Input()).build();
        var revision = env.fromSource(kafka, WatermarkStrategy.noWatermarks(), "Validated M3 Kafka")
            .uid("history-kafka-source").keyBy(ignored -> runId)
            .process(new HistoryAssembly(sourceId, runId, spec.get("baseline_cut").longValue(),
                                         spec.get("baseline_end").longValue())).uid("history-revision-order");
        String quarantine = topicPrefix + ".quarantine";
        revision.getSideOutput(HistoryAssembly.REJECTED).sinkTo(KafkaSink.<String>builder()
            .setBootstrapServers(brokers).setProperty("acks", "all").setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer((value, context, timestamp) -> {
                try {
                    byte[] key = JSON.readTree(value).get("id").asText().getBytes(UTF_8);
                    return new ProducerRecord<>(quarantine, key, value.getBytes(UTF_8));
                } catch (JsonProcessingException error) {
                    throw new IllegalStateException(error);
                }
            }).build()).uid("history-quarantine-sink");

        var catalog = new HistoryCatalog(spec.get("catalog").asText(), spec.get("s3").asText(),
                                         spec.get("warehouse").asText());
        for (HistoryTable table : HistoryTable.values()) {
            attach(revision, catalog, spec.get("namespace").asText(), table, group);
        }
        var client = env.executeAsync("AEGIS Iceberg " + group);
        System.out.println("JOB " + client.getJobID());
        Thread shutdown = new Thread(() -> {
            try {
                System.in.read();
                client.cancel().get();
            } catch (Exception failure) {
                failure.printStackTrace();
            }
        });
        shutdown.setDaemon(true);
        shutdown.start();
        try {
            client.getJobExecutionResult().get();
        } catch (ExecutionException failure) {
            if (ExceptionUtils.findThrowable(failure, JobCancellationException.class).isEmpty()) {
                throw failure;
            }
            System.out.println("CANCELED");
        }
    }

    private static void attach(DataStream<String> revisions, HistoryCatalog catalog, String namespace,
                               HistoryTable target, String group) throws IOException {
        var id = TableIdentifier.of(namespace, target.name);
        var loader = TableLoader.fromCatalog(catalog, id);
        try (var client = catalog.loadCatalog()) {
            var table = client.loadTable(id);
            if (table.schema().columns().size() != target.width || !table.spec().isUnpartitioned()
                    || !"1".equals(table.properties().get("aegis.history.contract-version"))) {
                throw new IllegalArgumentException("Expected the unpartitioned v1 writer contract for " + id);
            }
            var rowType = InternalTypeInfo.of(FlinkSchemaUtil.convert(table.schema()));
            var rows = revisions.<RowData>flatMap((text, out) -> rows(JSON.readTree(text), target, out))
                .returns(rowType).uid("history-rows-" + target.name);
            IcebergSink.forRowData(rows).tableLoader(loader).writeParallelism(1).upsert(false)
                .uidSuffix("history-" + target.name).snapshotProperties(Map.of("aegis.writer.group", group))
                .append();
        }
    }

    private static void rows(JsonNode revision, HistoryTable table, Collector<RowData> out) {
        switch (table) {
            case HEADER -> {
                var row = common(revision, table.width);
                row.setField(7, revision.get("gross").longValue());
                row.setField(8, string(revision, "currency"));
                row.setField(9, TimestampData.fromInstant(Instant.parse(revision.get("occurred_at").textValue())));
                out.collect(row);
            }
            case LINE -> {
                int line = 0;
                for (var amount : revision.get("line_nets")) {
                    var row = common(revision, table.width);
                    row.setField(7, ++line);
                    row.setField(8, amount.longValue());
                    out.collect(row);
                }
            }
            case TAX -> {
                var row = common(revision, table.width);
                row.setField(7, revision.get("tax").longValue());
                out.collect(row);
            }
        }
    }

    private static GenericRowData common(JsonNode revision, int width) {
        var row = new GenericRowData(width);
        row.setField(0, string(revision, "source_id"));
        row.setField(1, string(revision, "run_id"));
        row.setField(2, revision.get("seq").longValue());
        row.setField(3, revision.get("invoice_id").longValue());
        row.setField(4, string(revision, "revision_id"));
        row.setField(5, string(revision, "input_kind"));
        row.setField(6, 1);
        return row;
    }

    private static StringData string(JsonNode row, String field) {
        return StringData.fromString(row.get(field).textValue());
    }
}
