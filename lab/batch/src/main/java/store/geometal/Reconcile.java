package store.geometal;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/** Recompute every admission decision from the original arrival sequence, independently of Flink. */
public final class Reconcile {
    private static final String RAW_SCHEMA =
            "seq LONG, delivery STRING, shop INT, order_id LONG, event_ms LONG, cents INT, points INT";
    private static final String RESULT_SCHEMA =
            "seq LONG, shop INT, order_id LONG, outcome STRING, points INT, alert INT, late INT, skew LONG";

    private static String warehouse(SparkSession.Builder builder, Path root) {
        String endpoint = System.getenv("MINIO_ENDPOINT");
        if (endpoint == null) return root.resolve("iceberg").toUri().toString();
        URI uri = URI.create(endpoint);
        if (!java.util.Set.of("minio", "localhost", "127.0.0.1").contains(uri.getHost())) {
            throw new IllegalArgumentException("Use only the isolated lab object store");
        }
        String key = System.getenv("MINIO_ROOT_USER");
        String secret = System.getenv("MINIO_ROOT_PASSWORD");
        String bucket = "rewards-" + UUID.randomUUID();
        try (var client = S3Client.builder().region(Region.US_EAST_1).endpointOverride(uri)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(key, secret)))
                .forcePathStyle(true).build()) {
            client.createBucket(request -> request.bucket(bucket));
        }
        builder.config("spark.sql.catalog.lab.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                .config("spark.sql.catalog.lab.s3.endpoint", endpoint)
                .config("spark.sql.catalog.lab.s3.path-style-access", "true")
                .config("spark.sql.catalog.lab.client.region", "us-east-1")
                .config("spark.sql.catalog.lab.s3.access-key-id", key)
                .config("spark.sql.catalog.lab.s3.secret-access-key", secret);
        return "s3://" + bucket + "/warehouse";
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]).toAbsolutePath();
        long sent = Long.parseLong(Files.readString(root.resolve("sent")));
        var builder = SparkSession.builder().appName("Independently reconcile rewards")
                .master("local[3]").config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", "12")
                .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.lab.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
                .config("spark.sql.catalog.lab.uri", "jdbc:h2:" + root.resolve("catalog"))
                .config("spark.sql.catalog.lab.jdbc.schema-version", "V1");
        String location = warehouse(builder, root);
        try (var spark = builder.config("spark.sql.catalog.lab.warehouse", location).getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.audit");
            var raw = spark.read().schema(RAW_SCHEMA).option("mode", "FAILFAST")
                    .csv(root.resolve("deliveries.csv").toString());
            raw.writeTo("lab.audit.source").using("iceberg").createOrReplace();
            var expected = spark.sql("""
                WITH ranked AS (
                  SELECT seq, shop, order_id, cents, points,
                         first_value(points) OVER w AS original,
                         row_number() OVER w AS attempt
                  FROM lab.audit.source
                  WINDOW w AS (PARTITION BY shop, order_id ORDER BY seq)
                )
                SELECT seq, shop, order_id,
                       CASE WHEN attempt=1 THEN 'applied' WHEN points=original THEN 'duplicate'
                            ELSE 'conflict' END outcome,
                       IF(attempt=1, points, 0) points,
                       IF(attempt=1 AND cents>=99000, 1, 0) alert
                FROM ranked
                """).cache();
            Dataset<Row> decisions = spark.read().schema(RESULT_SCHEMA).option("mode", "FAILFAST")
                    .csv(root.resolve("decisions").resolve("part-*").toString()).cache();
            decisions.createOrReplaceTempView("decisions");
            Dataset<Row> actual = decisions.select("seq","shop","order_id","outcome","points","alert");
            // EXCEPT ALL checks multiplicity. Losing one order and duplicating another
            // with identical point values would pass a comparison based on totals.
            long missing = expected.exceptAll(actual).count();
            long unexpected = actual.exceptAll(expected).count();
            if (missing != 0 || unexpected != 0 || expected.count() != sent) {
                throw new IllegalStateException("Missing " + missing + ", unexpected " + unexpected);
            }
            String storage = location.startsWith("s3:") ? "MinIO" : "local filesystem";
            var summary = spark.sql("""
                SELECT count(*) AS deliveries, count_if(outcome='applied') AS awarded,
                       count_if(outcome='duplicate') AS duplicates,
                       count_if(outcome='conflict') AS conflicts, sum(points) AS points,
                       sum(alert) AS high_value_alerts, sum(late) AS behind_watermark,
                       count_if(skew>0) AS out_of_order, max(skew) AS max_skew_ms
                FROM decisions
                """);
            summary.withColumn("verified_missing", org.apache.spark.sql.functions.lit(missing))
                    .withColumn("verified_unexpected", org.apache.spark.sql.functions.lit(unexpected))
                    .withColumn("iceberg_store", org.apache.spark.sql.functions.lit(storage))
                    .writeTo("lab.audit.reconciliation").using("iceberg").createOrReplace();
            String json = spark.table("lab.audit.reconciliation").toJSON().first();
            Files.writeString(root.resolve("reconciliation.json"), json + "\n");
            System.out.println(json);
        }
    }
}
