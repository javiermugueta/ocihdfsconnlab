import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.format_number;
import static org.apache.spark.sql.functions.from_unixtime;
import static org.apache.spark.sql.functions.hour;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.to_date;
import static org.apache.spark.sql.functions.when;

public class BankingRiskAggregationSparkOCI {
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE;
    private static final String CSV_HEADER = "txn_id,account_id,txn_epoch_ms,amount,country,channel,merchant_category";
    private static final String[] COUNTRIES = {"ES", "ES", "ES", "ES", "FR", "DE", "GB", "US"};
    private static final String[] CHANNELS = {"POS", "ATM", "TRANSFER", "CARD_NOT_PRESENT"};
    private static final String[] CATEGORIES = {"GROCERY", "TRAVEL", "PAYMENT", "WITHDRAWAL", "ELECTRONICS"};

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);

        LocalDate runDate = LocalDate.parse(
                params.getOrDefault("run-date", DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC))),
                DATE_FORMATTER);

        String profile = params.getOrDefault("profile", "oci");
        boolean legacyProfile = "legacy".equalsIgnoreCase(profile);

        String ociBucket = params.getOrDefault("oci-bucket", "your-bucket");
        String ociNamespace = params.getOrDefault("oci-namespace", "your-namespace");
        String ociPrefix = params.getOrDefault("oci-prefix", "banking/risk");

        String defaultInput = legacyProfile
                ? "hdfs://localhost:9000/data/landing/banking/transactions/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv"
                : "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/input/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv";
        String defaultOutput = legacyProfile
                ? "hdfs://localhost:9000/data/warehouse/risk/account_daily_spark/dt=" + DATE_FORMATTER.format(runDate)
                : "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/output_spark/account_daily/dt=" + DATE_FORMATTER.format(runDate);

        String input = params.getOrDefault("input", defaultInput);
        String output = params.getOrDefault("output", defaultOutput);
        String coreSite = params.get("core-site");
        int rows = Integer.parseInt(params.getOrDefault("rows", "500000"));
        int outputPartitions = Integer.parseInt(params.getOrDefault("output-partitions", "64"));
        boolean generate = Boolean.parseBoolean(params.getOrDefault("generate", "false"));
        boolean generateOnly = Boolean.parseBoolean(params.getOrDefault("generate-only", "false"));

        SparkSession spark = SparkSession.builder()
                .appName("banking-risk-aggregation-spark")
                .getOrCreate();

        if (coreSite != null && !coreSite.isBlank()) {
            spark.sparkContext().hadoopConfiguration().addResource(new Path(coreSite));
        }

        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        Path inputPath = new Path(input);
        Path outputPath = new Path(output);

        if (generate) {
            generateSyntheticDataset(hadoopConf, inputPath, rows);
            if (generateOnly) {
                System.out.println("Data generation completed at " + inputPath + " (generate-only=true)");
                spark.stop();
                return;
            }
        }

        StructType schema = new StructType()
                .add("txn_id", DataTypes.StringType, false)
                .add("account_id", DataTypes.StringType, false)
                .add("txn_epoch_ms", DataTypes.LongType, false)
                .add("amount", DataTypes.DoubleType, false)
                .add("country", DataTypes.StringType, false)
                .add("channel", DataTypes.StringType, false)
                .add("merchant_category", DataTypes.StringType, false);

        Dataset<Row> base = spark.read()
                .option("header", "true")
                .schema(schema)
                .csv(input);

        Column eventTs = from_unixtime(col("txn_epoch_ms").divide(1000));
        Column riskScore = when(col("amount").geq(5000.0), lit(3)).otherwise(lit(0))
                .plus(when(col("country").notEqual("ES"), lit(2)).otherwise(lit(0)))
                .plus(when(col("channel").equalTo("CARD_NOT_PRESENT"), lit(1)).otherwise(lit(0)))
                .plus(when(hour(eventTs).lt(6), lit(1)).otherwise(lit(0)));

        Dataset<Row> agg = base
                .withColumn("txn_day", to_date(eventTs))
                .withColumn("risk_score", riskScore)
                .withColumn("high_risk", when(col("risk_score").geq(4), lit(1)).otherwise(lit(0)))
                .groupBy(col("account_id"), col("txn_day"))
                .agg(
                        count(lit(1)).alias("tx_count"),
                        sum(col("amount")).alias("total_amount"),
                        avg(col("amount")).alias("avg_amount"),
                        sum(col("high_risk")).alias("high_risk_count"),
                        sum(col("risk_score")).alias("risk_score_sum"))
                .withColumn("high_risk_ratio", col("high_risk_count").cast("double").divide(col("tx_count")))
                .select(
                        concat(col("account_id"), lit("|"), date_format(col("txn_day"), "yyyy-MM-dd")).alias("out_key"),
                        concat(
                                lit("tx_count="), col("tx_count").cast("string"),
                                lit(",total_amount="), format_number(col("total_amount"), 2),
                                lit(",avg_amount="), format_number(col("avg_amount"), 2),
                                lit(",high_risk_count="), col("high_risk_count").cast("string"),
                                lit(",high_risk_ratio="), format_number(col("high_risk_ratio"), 4),
                                lit(",risk_score_sum="), col("risk_score_sum").cast("string")
                        ).alias("out_value"))
                .orderBy(col("out_key"));

        Dataset<String> outputLines = agg.select(
                        concat(col("out_key"), lit("\t"), col("out_value")).alias("line"))
                .as(Encoders.STRING());

        try (FileSystem fs = outputPath.getFileSystem(hadoopConf)) {
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }
        }

        outputLines.repartition(outputPartitions).write().mode("overwrite").text(output);

        Dataset<String> sample = spark.read().textFile(output + "/part-*").limit(25);
        System.out.println("Sample output from " + output + ":");
        sample.collectAsList().forEach(line -> System.out.println("  " + line));

        spark.stop();
    }

    private static void generateSyntheticDataset(Configuration conf, Path inputPath, int rows) throws IOException {
        try (FileSystem fs = inputPath.getFileSystem(conf)) {
            Path parent = inputPath.getParent();
            if (parent != null && !fs.exists(parent)) {
                fs.mkdirs(parent);
            }
            if (fs.exists(inputPath)) {
                fs.delete(inputPath, false);
            }

            Random random = new Random(42L);
            long now = System.currentTimeMillis();
            long thirtyDaysMillis = 30L * 24L * 60L * 60L * 1000L;

            try (FSDataOutputStream out = fs.create(inputPath, true)) {
                out.write((CSV_HEADER + "\n").getBytes(StandardCharsets.UTF_8));
                for (int i = 1; i <= rows; i++) {
                    String txnId = String.format("TXN%09d", i);
                    String accountId = String.format("ACC%06d", 1 + random.nextInt(12000));
                    long epochMs = now - Math.abs(random.nextLong() % thirtyDaysMillis);

                    double amount = random.nextDouble() * 2500.0;
                    if (random.nextDouble() < 0.03) {
                        amount += 5000.0 + random.nextDouble() * 9000.0;
                    }

                    String country = COUNTRIES[random.nextInt(COUNTRIES.length)];
                    String channel = CHANNELS[random.nextInt(CHANNELS.length)];
                    String category = CATEGORIES[random.nextInt(CATEGORIES.length)];

                    String line = String.format(
                            "%s,%s,%d,%.2f,%s,%s,%s%n",
                            txnId, accountId, epochMs, amount, country, channel, category);
                    out.write(line.getBytes(StandardCharsets.UTF_8));
                }
            }
        }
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
