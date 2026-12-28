package aegis.lakehouse;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.rest.RESTCatalog;

/** Read exact history snapshots or run one offline, unpartitioned file rewrite in the maintenance drill. */
public final class HistoryMaintenance {
    private HistoryMaintenance() {}

    public static void main(String[] args) throws Exception {
        String action = args[0];
        String uri = args[1];
        TableIdentifier identifier = TableIdentifier.parse(args[4]);
        try (var catalog = new RESTCatalog()) {
            catalog.initialize("aegis-maintenance", Map.ofEntries(
                Map.entry("uri", uri), Map.entry("warehouse", args[3]), Map.entry("rest.auth.type", "oauth2"),
                Map.entry("oauth2-server-uri", uri + "/v1/oauth/tokens"),
                Map.entry("credential", System.getenv("AEGIS_REST_CREDENTIAL")),
                Map.entry("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"), Map.entry("s3.endpoint", args[2]),
                Map.entry("s3.path-style-access", "true"), Map.entry("client.region", "us-east-1"),
                Map.entry("s3.access-key-id", System.getenv("AEGIS_S3_ACCESS_KEY")),
                Map.entry("s3.secret-access-key", System.getenv("AEGIS_S3_SECRET_KEY"))));
            var table = catalog.loadTable(identifier);
            switch (action) {
                case "read" -> {
                    for (int index = 5; index < args.length; index++) {
                        read(table, Long.parseLong(args[index]));
                    }
                }
                case "compact" -> {
                    if (!identifier.namespace().toString().equals("m4_evolution")) {
                        throw new IllegalArgumentException("The rewrite is scoped to the offline maintenance drill");
                    }
                    compact(table, Long.parseLong(args[5]));
                }
                default -> throw new IllegalArgumentException("Expected read or compact");
            }
        }
    }

    private static void read(Table table, long snapshotId) throws Exception {
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
            for (Record row : rows) {
                Integer line = table.schema().findField("line") == null ? null : (Integer) row.getField("line");
                String amount = table.schema().findField("gross_fils") != null ? "gross_fils"
                    : line != null ? "net_fils" : "tax_fils";
                System.out.printf("%d,%s,%s,%d,%d,%s,%s,%d,%d%n", snapshotId, row.getField("source_id"),
                    row.getField("run_id"), row.getField("seq"), row.getField("invoice_id"),
                    row.getField("revision_id"), row.getField("input_kind"), line == null ? 0 : line,
                    row.getField(amount));
            }
        }
    }

    private static void compact(Table table, long base) throws Exception {
        if (!table.spec().isUnpartitioned() || table.currentSnapshot().snapshotId() != base) {
            throw new IllegalArgumentException("Expected the current unpartitioned snapshot");
        }
        var files = new HashSet<DataFile>();
        try (var tasks = table.newScan().useSnapshot(base).planFiles()) {
            for (var task : tasks) {
                if (!task.deletes().isEmpty()) {
                    throw new IllegalArgumentException("The fixture expects data files without row deletes");
                }
                files.add(task.file().copy());
            }
        }
        if (files.size() < 2) {
            throw new IllegalArgumentException("Compaction needs at least two input files");
        }
        String path = table.location() + "/data/compacted-" + UUID.randomUUID() + ".parquet";
        var output = EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(path));
        var factory = new GenericFileWriterFactory.Builder(table).dataFileFormat(FileFormat.PARQUET).build();
        DataWriter<Record> writer = factory.newDataWriter(output, table.spec(), null);
        try (writer; var rows = IcebergGenerics.read(table).useSnapshot(base).build()) {
            for (Record row : rows) {
                writer.write(row);
            }
        }
        var rewrite = table.newRewrite().validateFromSnapshot(base).set("aegis.maintenance", "rewrite_data_files");
        for (DataFile file : files) {
            rewrite.deleteFile(file);
        }
        rewrite.addFile(writer.toDataFile()).commit();
        table.refresh();
        System.out.println(table.currentSnapshot().snapshotId());
    }
}
