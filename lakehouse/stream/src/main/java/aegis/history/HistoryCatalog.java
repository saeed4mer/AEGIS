package aegis.history;

import java.util.Map;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.rest.RESTCatalog;

/** Resolve credentials locally at runtime so the loader's serialized settings contain endpoint URLs only. */
record HistoryCatalog(String uri, String s3, String warehouse) implements CatalogLoader {
    @Override
    public RESTCatalog loadCatalog() {
        var catalog = new RESTCatalog();
        catalog.initialize("aegis-history", Map.of(
            "uri", uri, "warehouse", warehouse,
            "rest.auth.type", "oauth2", "oauth2-server-uri", uri + "/v1/oauth/tokens",
            "credential", System.getenv("AEGIS_REST_CREDENTIAL"),
            "io-impl", "org.apache.iceberg.aws.s3.S3FileIO", "s3.endpoint", s3,
            "s3.path-style-access", "true", "client.region", "us-east-1"));
        return catalog;
    }

    @Override
    public HistoryCatalog clone() {
        return new HistoryCatalog(uri, s3, warehouse);
    }
}
