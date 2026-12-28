package aegis.lakehouse;

import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.rest.RESTCatalog;

/** Finite Iceberg REST client for the disposable M4A table. */
public final class SnapshotProbe {
    private SnapshotProbe() {}

    public static void main(String[] args) throws Exception {
        String operation = args[0];
        TableIdentifier name = TableIdentifier.parse(args[3]);
        if (name.namespace().levels().length != 1 || !name.namespace().level(0).startsWith("m4a_probe_")) {
            throw new IllegalArgumentException("Expected an M4A probe namespace");
        }
        try (RESTCatalog catalog = new RESTCatalog()) {
            String accessKey = System.getenv("AEGIS_S3_ACCESS_KEY");
            String secretKey = System.getenv("AEGIS_S3_SECRET_KEY");
            catalog.initialize("aegis-m4a", Map.ofEntries(
                Map.entry("uri", args[1]),
                Map.entry("warehouse", "s3://aegis-m4a-probe"),
                Map.entry("rest.auth.type", "oauth2"),
                Map.entry("oauth2-server-uri", args[1] + "/v1/oauth/tokens"),
                Map.entry("credential", System.getenv("AEGIS_REST_CREDENTIAL")),
                Map.entry("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"),
                Map.entry("s3.endpoint", args[2]),
                Map.entry("s3.path-style-access", "true"),
                Map.entry("client.region", "us-east-1"),
                Map.entry("s3.access-key-id", accessKey),
                Map.entry("s3.secret-access-key", secretKey)
            ));
            Table table = catalog.loadTable(name);
            if ("append".equals(operation)) {
                append(table);
            } else if ("read".equals(operation)) {
                for (int index = 4; index < args.length; index++) {
                    read(table, Long.parseLong(args[index]));
                }
            } else {
                throw new IllegalArgumentException("Expected append or read");
            }
        }
    }

    private static void append(Table table) throws Exception {
        Record row = GenericRecord.create(table.schema()).copy(Map.of("revision", 2L, "amount_fils", 250L));
        String path = table.location() + "/data/java-" + UUID.randomUUID() + ".parquet";
        var output = EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(path));
        var factory = new GenericFileWriterFactory.Builder(table).dataFileFormat(FileFormat.PARQUET).build();
        DataWriter<Record> writer = factory.newDataWriter(output, table.spec(), null);
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).set("aegis.probe.writer", "java").commit();
        table.refresh();
        System.out.println(table.currentSnapshot().snapshotId());
    }

    private static void read(Table table, long snapshotId) throws Exception {
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
            for (Record row : rows) {
                System.out.printf("%d,%d,%d%n", snapshotId, row.getField("revision"), row.getField("amount_fils"));
            }
        }
    }
}
