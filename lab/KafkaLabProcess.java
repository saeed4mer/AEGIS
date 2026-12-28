import java.io.IOException;
import java.util.Arrays;

public final class KafkaLabProcess {
    public static void main(String[] args) throws Exception {
        // The supervisor closes stdin to run Kafka's JVM shutdown hooks, including on Windows.
        Thread shutdown = new Thread(() -> {
            try {
                System.in.read();
            } catch (IOException ignored) {
                // A broken supervisor pipe also requests shutdown.
            }
            System.exit(0);
        }, "aegis-shutdown");
        shutdown.setDaemon(true);
        shutdown.start();

        String[] config = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "broker" -> kafka.Kafka.main(config);
            case "connect" -> org.apache.kafka.connect.cli.ConnectDistributed.main(config);
            default -> throw new IllegalArgumentException("Unknown Kafka process " + args[0]);
        }
    }
}
