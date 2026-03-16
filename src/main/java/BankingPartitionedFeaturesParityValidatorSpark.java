import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.HashMap;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.format_number;
import static org.apache.spark.sql.functions.lit;

public class BankingPartitionedFeaturesParityValidatorSpark {
    public static void main(String[] args) {
        Map<String, String> params = parseArgs(args);
        String leftPath = required(params, "left");
        String rightPath = required(params, "right");
        boolean failOnDiff = Boolean.parseBoolean(params.getOrDefault("fail-on-diff", "true"));
        int sampleSize = Integer.parseInt(params.getOrDefault("sample-size", "20"));

        SparkSession spark = SparkSession.builder()
                .appName("banking-partitioned-features-parity-validator")
                .getOrCreate();

        Dataset<Row> left = normalized(spark.read()
                        .option("basePath", leftPath)
                        .parquet(trimTrailingSlash(leftPath) + "/dt=*/country=*"))
                .withColumnRenamed("value", "left_value")
                .alias("l");
        Dataset<Row> right = normalized(spark.read()
                        .option("basePath", rightPath)
                        .parquet(trimTrailingSlash(rightPath) + "/dt=*/country=*"))
                .withColumnRenamed("value", "right_value")
                .alias("r");

        Dataset<Row> joined = left.join(right, col("l.key").equalTo(col("r.key")), "full_outer")
                .select(
                        expr("coalesce(l.key, r.key)").alias("key"),
                        col("l.left_value").alias("left_value"),
                        col("r.right_value").alias("right_value"),
                        expr("l.left_value is null").alias("left_missing"),
                        expr("r.right_value is null").alias("right_missing"),
                        expr("l.left_value is not null and r.right_value is not null and l.left_value <> r.right_value").alias("mismatch")
                );

        Row summary = joined.agg(
                expr("sum(case when left_missing then 1 else 0 end)").alias("left_missing_count"),
                expr("sum(case when right_missing then 1 else 0 end)").alias("right_missing_count"),
                expr("sum(case when mismatch then 1 else 0 end)").alias("mismatch_count"),
                expr("sum(case when not left_missing and not right_missing and not mismatch then 1 else 0 end)").alias("matched_count"),
                count(lit(1)).alias("total_compared")
        ).first();

        long leftMissing = summary.getAs("left_missing_count");
        long rightMissing = summary.getAs("right_missing_count");
        long mismatch = summary.getAs("mismatch_count");
        long matched = summary.getAs("matched_count");
        long total = summary.getAs("total_compared");

        System.out.println("Partitioned parity validation summary:");
        System.out.println("  left path:  " + leftPath);
        System.out.println("  right path: " + rightPath);
        System.out.println("  total keys: " + total);
        System.out.println("  matched: " + matched);
        System.out.println("  left missing: " + leftMissing);
        System.out.println("  right missing: " + rightMissing);
        System.out.println("  value mismatches: " + mismatch);

        Dataset<Row> diffSample = joined
                .filter(col("left_missing").or(col("right_missing")).or(col("mismatch")))
                .select("key", "left_value", "right_value")
                .limit(sampleSize);

        long diffCount = leftMissing + rightMissing + mismatch;
        if (diffCount > 0) {
            System.out.println("Sample differences:");
            diffSample.collectAsList().forEach(r ->
                    System.out.println("  key=" + r.getString(0)
                            + " | left=" + String.valueOf(r.get(1))
                            + " | right=" + String.valueOf(r.get(2))));
        } else {
            System.out.println("No differences found.");
        }

        spark.stop();

        if (failOnDiff && diffCount > 0) {
            throw new IllegalStateException("Partitioned parity validation failed with " + diffCount + " differences");
        }
    }

    private static Dataset<Row> normalized(Dataset<Row> source) {
        return source.selectExpr(
                        "concat(customer_id, '|', dt, '|', country) as key",
                        "concat(" +
                                "'txn_count=', cast(txn_count as string), " +
                                "',net_amount=', format_number(net_amount, 2), " +
                                "',large_txn_count=', cast(large_txn_count as string)" +
                                ") as value")
                .orderBy("key");
    }

    private static String required(Map<String, String> params, String key) {
        String value = params.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required parameter --" + key);
        }
        return value;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> values = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                int idx = arg.indexOf('=');
                values.put(arg.substring(2, idx), arg.substring(idx + 1));
            }
        }
        return values;
    }

    private static String trimTrailingSlash(String path) {
        if (path.endsWith("/")) {
            return path.substring(0, path.length() - 1);
        }
        return path;
    }
}
