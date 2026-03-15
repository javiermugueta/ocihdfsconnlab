import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.lit;

public class SparkHiveStyleBenchmark {
    public static void main(String[] args) {
        Map<String, String> params = parseArgs(args);

        long rows = Long.parseLong(params.getOrDefault("rows", "1000000"));
        boolean runHdfs = Boolean.parseBoolean(params.getOrDefault("run-hdfs", "true"));
        boolean runOci = Boolean.parseBoolean(params.getOrDefault("run-oci", "true"));
        String sparkMaster = params.getOrDefault("spark-master", "local[*]");

        String coreSitePath = params.getOrDefault("core-site", "/tmp/core-site.xml");
        String hdfsBase = params.getOrDefault("hdfs-base", "hdfs://localhost:9000/hdfscomp/hive-style-benchmark");
        String ociBase = params.getOrDefault("oci-base", "oci://hdfscomp@axjdbahuj08e/hdfscomp/hive-style-benchmark");

        SparkSession spark = SparkSession.builder()
                .appName("SparkHiveStyleBenchmark")
                .master(sparkMaster)
                .config("spark.sql.shuffle.partitions", "16")
                .config("spark.driver.extraJavaOptions", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
                .getOrCreate();

        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        hadoopConf.addResource(new Path(coreSitePath));

        System.out.println("=== Spark Hive-Style Benchmark ===");
        System.out.println("rows=" + rows);
        System.out.println("spark-master=" + sparkMaster);
        System.out.println("run-hdfs=" + runHdfs + " | run-oci=" + runOci);
        System.out.println("core-site=" + coreSitePath);
        System.out.println("==================================");

        if (runHdfs) {
            runSingle(spark, "HDFS", "hive_bench_hdfs", hdfsBase + "/table", rows);
        }

        if (runOci) {
            runSingle(spark, "OCI", "hive_bench_oci", ociBase + "/table", rows);
        }

        spark.stop();
    }

    private static void runSingle(SparkSession spark, String label, String tableName, String location, long rows) {
        spark.sql("DROP TABLE IF EXISTS " + tableName);
        String dataLocation = location + "/data";

        Dataset<Row> source = spark.range(rows)
                .select(
                        col("id").alias("id"),
                        expr("unix_millis(current_timestamp()) - (id % 1000000)").alias("event_ts"),
                        expr("CASE (id % 5) " +
                                "WHEN 0 THEN 'Madrid' " +
                                "WHEN 1 THEN 'Barcelona' " +
                                "WHEN 2 THEN 'Valencia' " +
                                "WHEN 3 THEN 'Sevilla' " +
                                "ELSE 'Bilbao' END").alias("city"),
                        expr("CASE (id % 5) " +
                                "WHEN 0 THEN 'tech' " +
                                "WHEN 1 THEN 'retail' " +
                                "WHEN 2 THEN 'finance' " +
                                "WHEN 3 THEN 'travel' " +
                                "ELSE 'media' END").alias("category"),
                        expr("10.0 + (id % 990)").alias("amount")
                );

        long writeStart = System.nanoTime();
        source.coalesce(1).write().mode("overwrite").option("header", "false").csv(dataLocation);
        spark.sql(
                "CREATE TABLE " + tableName + " (id BIGINT, event_ts BIGINT, city STRING, category STRING, amount DOUBLE) "
                        + "USING CSV OPTIONS (path '" + dataLocation + "', header 'false')"
        );
        long writeNanos = System.nanoTime() - writeStart;

        long queryStart = System.nanoTime();
        List<Row> results = spark.sql(
                "SELECT category, COUNT(*) AS cnt FROM " + tableName + " GROUP BY category ORDER BY category"
        ).collectAsList();
        long queryNanos = System.nanoTime() - queryStart;

        System.out.println();
        System.out.println(">>> " + label + " <<<");
        System.out.println("table=" + tableName);
        System.out.println("location=" + dataLocation);
        System.out.printf("%s hive-style insert: %.3f s%n", label, writeNanos / 1_000_000_000.0);
        System.out.printf("%s hive-style query: %.3f s%n", label, queryNanos / 1_000_000_000.0);
        for (Row row : results) {
            System.out.println("  " + row.getString(0) + "\t" + row.getLong(1));
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> params = new HashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                continue;
            }
            int idx = arg.indexOf('=');
            if (idx < 0) {
                continue;
            }
            String key = arg.substring(2, idx).trim();
            String value = arg.substring(idx + 1).trim();
            if (!key.isEmpty()) {
                params.put(key, value);
            }
        }
        return params;
    }
}
