package aegis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.runtime.client.JobCancellationException;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class RevisionJob {
    static final ObjectMapper JSON = new ObjectMapper();

    // Keep the actual input position even when the payload cannot be decoded.
    static final class Input implements KafkaRecordDeserializationSchema<String> {
        private final boolean drill;

        Input(boolean drill) {
            this.drill = drill;
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> message, Collector<String> out) throws IOException {
            ObjectNode record = JSON.createObjectNode();
            record.put("input", message.topic()).put("partition", message.partition()).put("offset", message.offset());
            try {
                if (drill) {
                    JsonNode wrapped = JSON.readTree(message.value());
                    record.set("topic", wrapped.path("topic"));
                    record.set("key", wrapped.path("key"));
                    record.set("value", wrapped.path("value"));
                } else {
                    record.put("topic", message.topic());
                    record.set("key", JSON.readTree(message.key()));
                    record.set("value", JSON.readTree(message.value()));
                }
            } catch (IOException | IllegalArgumentException error) {
                record.put("badKey", message.key()).put("badValue", message.value());
            }
            out.collect(record.toString());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }

    static long timestamp(String input) {
        try {
            JsonNode value = JSON.readTree(input).path("value");
            return value.has("source") ? value.path("source").path("ts_ms").asLong(0)
                                       : value.path("ts_ms").asLong(0);
        } catch (IOException error) {
            throw new IllegalStateException(error);
        }
    }

    static final class Output implements KafkaRecordSerializationSchema<String> {
        private final String prefix;

        Output(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(String result, KafkaSinkContext context, Long timestamp) {
            try {
                JsonNode parsed = JSON.readTree(result);
                String topic = prefix + "." + parsed.get("channel").textValue();
                byte[] key = parsed.get("id").textValue().getBytes(UTF_8);
                return new ProducerRecord<>(topic, key, result.getBytes(UTF_8));
            } catch (IOException error) {
                throw new IllegalStateException(error);
            }
        }
    }

    public static void main(String[] args) {
        try {
            execute(args);
        } catch (Exception failure) {
            failure.printStackTrace();
            System.exit(1);
        }
    }

    private static void execute(String[] args) throws Exception {
        String brokers = args[0];
        String prefix = args[1];
        boolean drill = switch (args[2]) {
            case "live" -> false;
            case "drill" -> true;
            default -> throw new IllegalArgumentException("Expected live or drill");
        };
        String namespace = drill ? prefix + ".drill" : prefix;
        Configuration config = new Configuration();
        config.setString("execution.checkpointing.dir", Path.of(args[3]).toUri().toString());
        config.setString("execution.checkpointing.storage", "filesystem");
        config.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        config.setString("execution.checkpointing.num-retained", "3");
        config.setString("restart-strategy.type", "none");
        config.setString("taskmanager.memory.network.min", "32m");
        config.setString("taskmanager.memory.network.max", "32m");
        config.setString("taskmanager.memory.managed.size", "32m");
        config.setString("rest.bind-address", "127.0.0.1");
        config.setString("rest.bind-port", "0");
        if (args.length > 5) {
            config.setString("execution.state-recovery.path", Path.of(args[5]).toUri().toString());
        }
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.enableCheckpointing(2000);
        List<String> topics = drill ? List.of(namespace + ".input") :
            List.of(prefix + ".business.invoice_header", prefix + ".business.invoice_line",
                    prefix + ".business.invoice_tax", prefix + ".transaction");
        var source = KafkaSource.<String>builder()
            .setBootstrapServers(brokers).setTopics(topics).setGroupId(namespace + ".flink")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setProperty("enable.auto.commit", "false")
            .setDeserializer(new Input(drill)).build();
        var sink = KafkaSink.<String>builder()
            .setBootstrapServers(brokers)
            .setProperty("acks", "all")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(new Output(namespace)).build();

        var watermarks = WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(2))
            .withTimestampAssigner((input, previous) -> timestamp(input));
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Invoice CDC").uid("invoice-source")
            .assignTimestampsAndWatermarks(watermarks)
            .keyBy(input -> prefix)
            .process(new Assemble(prefix, Long.parseLong(args[4]))).uid("assemble-revision")
            .sinkTo(sink).uid("revision-output");

        var client = env.executeAsync("AEGIS " + namespace);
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
            // The per-job MiniCluster has already closed when the result arrives.
            if (ExceptionUtils.findThrowable(failure, JobCancellationException.class).isEmpty()) {
                throw failure;
            }
            System.out.println("CANCELED");
        }
    }
}
