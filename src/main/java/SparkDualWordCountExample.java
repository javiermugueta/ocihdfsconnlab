import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.lower;
import static org.apache.spark.sql.functions.split;

public class SparkDualWordCountExample {
    public static void main(String[] args) {
        Map<String, String> params = parseArgs(args);

        long rows = Long.parseLong(params.getOrDefault("rows", "10000000"));
        boolean runHdfs = Boolean.parseBoolean(params.getOrDefault("run-hdfs", "true"));
        boolean runOci = Boolean.parseBoolean(params.getOrDefault("run-oci", "true"));
        String sparkMaster = params.getOrDefault("spark-master", "local[*]");

        String coreSitePath = params.getOrDefault("core-site", "/tmp/core-site.xml");
        String hdfsBase = params.getOrDefault("hdfs-base", "hdfs://localhost:9000/hdfscomp/spark-benchmark");
        String ociBase = params.getOrDefault("oci-base", "oci://hdfscomp@axjdbahuj08e/hdfscomp/spark-benchmark");

        SparkSession spark = SparkSession.builder()
                .appName("SparkDualWordCountExample")
                .master(sparkMaster)
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.driver.extraJavaOptions", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
                .getOrCreate();

        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        hadoopConf.addResource(new Path(coreSitePath));

        System.out.println("=== Spark Dual WordCount ===");
        System.out.println("rows=" + rows);
        System.out.println("spark-master=" + sparkMaster);
        System.out.println("run-hdfs=" + runHdfs + " | run-oci=" + runOci);
        System.out.println("core-site=" + coreSitePath);
        System.out.println("============================");

        if (runHdfs) {
            runSingle(spark, "HDFS", hdfsBase, rows);
        }
        if (runOci) {
            runSingle(spark, "OCI", ociBase, rows);
        }

        spark.stop();
    }

    private static void runSingle(SparkSession spark, String label, String basePath, long rows) {
        String inputPath = basePath + "/input";
        String outputPath = basePath + "/output";

        long writeStart = System.nanoTime();
        Dataset<Row> source = spark.range(rows)
                .select(
                        concat_ws(" ",
                                lit("hadoop"),
                                expr("CASE (id % 5) " +
                                        "WHEN 0 THEN 'tech' " +
                                        "WHEN 1 THEN 'retail' " +
                                        "WHEN 2 THEN 'finance' " +
                                        "WHEN 3 THEN 'travel' " +
                                        "ELSE 'media' END"),
                                lit("spark"),
                                lit("benchmark"))
                                .alias("value")
                );

        source.write().mode("overwrite").text(inputPath);
        long writeNanos = System.nanoTime() - writeStart;

        long wcStart = System.nanoTime();
        Dataset<Row> words = spark.read().text(inputPath)
                .select(explode(split(lower(col("value")), "\\s+")).alias("word"));

        Dataset<Row> counts = words.groupBy("word").count().orderBy(col("word"));
        counts.coalesce(1).write().mode("overwrite").option("header", "true").csv(outputPath);
        List<Row> top = counts.collectAsList();
        long wcNanos = System.nanoTime() - wcStart;

        System.out.println();
        System.out.println(">>> " + label + " <<<");
        System.out.println("base=" + basePath);
        System.out.printf("%s write text: %.3f s%n", label, writeNanos / 1_000_000_000.0);
        System.out.printf("%s wordcount+write: %.3f s%n", label, wcNanos / 1_000_000_000.0);
        for (Row row : top) {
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
