import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.HashMap;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.split;
import static org.apache.spark.sql.functions.sum;

public class BankingRiskOutputParityValidatorSpark {
    public static void main(String[] args) {
        Map<String, String> params = parseArgs(args);
        String leftPath = required(params, "left");
        String rightPath = required(params, "right");
        boolean failOnDiff = Boolean.parseBoolean(params.getOrDefault("fail-on-diff", "true"));
        int sampleSize = Integer.parseInt(params.getOrDefault("sample-size", "20"));

        SparkSession spark = SparkSession.builder()
                .appName("banking-risk-output-parity-validator")
                .getOrCreate();

        Dataset<Row> left = parseOutputDataset(spark, leftPath)
                .withColumnRenamed("value", "left_value")
                .alias("l");
        Dataset<Row> right = parseOutputDataset(spark, rightPath)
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
                sum(expr("case when left_missing then 1 else 0 end")).alias("left_missing_count"),
                sum(expr("case when right_missing then 1 else 0 end")).alias("right_missing_count"),
                sum(expr("case when mismatch then 1 else 0 end")).alias("mismatch_count"),
                sum(expr("case when not left_missing and not right_missing and not mismatch then 1 else 0 end")).alias("matched_count"),
                count(lit(1)).alias("total_compared")
        ).first();

        long leftMissing = summary.getAs("left_missing_count");
        long rightMissing = summary.getAs("right_missing_count");
        long mismatch = summary.getAs("mismatch_count");
        long matched = summary.getAs("matched_count");
        long total = summary.getAs("total_compared");

        System.out.println("Parity validation summary:");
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
            throw new IllegalStateException("Parity validation failed with " + diffCount + " differences");
        }
    }

    private static Dataset<Row> parseOutputDataset(SparkSession spark, String path) {
        Dataset<Row> raw = spark.read().text(path + "/part-*");
        return raw.select(
                split(col("value"), "\t").getItem(0).alias("key"),
                split(col("value"), "\t").getItem(1).alias("value")
        );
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
}
