import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;

public class BankingCustomerDailyFeaturesHiveSql {
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE;
    private static final String CSV_HEADER = "txn_id,customer_id,txn_epoch_ms,amount,txn_type,country,channel";
    private static final String[] COUNTRIES = {"ES", "ES", "ES", "ES", "FR", "DE", "GB", "US"};
    private static final String[] CHANNELS = {"POS", "ATM", "TRANSFER", "CARD_NOT_PRESENT"};

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);
        String profile = params.getOrDefault("profile", "legacy");
        boolean legacyProfile = "legacy".equalsIgnoreCase(profile);

        LocalDate runDate = LocalDate.parse(
                params.getOrDefault("run-date", DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC))),
                DATE_FORMATTER);

        String ociBucket = params.getOrDefault("oci-bucket", "your-bucket");
        String ociNamespace = params.getOrDefault("oci-namespace", "your-namespace");
        String ociPrefix = params.getOrDefault("oci-prefix", "banking/hive");

        String defaultInput = legacyProfile
                ? "hdfs://localhost:9000/data/hive/landing/banking_txn/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv"
                : "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/input/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv";
        String defaultOutput = legacyProfile
                ? "hdfs://localhost:9000/data/hive/warehouse/banking_features/dt=" + DATE_FORMATTER.format(runDate)
                : "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/output_spark/customer_daily_features/dt=" + DATE_FORMATTER.format(runDate);

        String input = params.getOrDefault("input", defaultInput);
        String output = params.getOrDefault("output", defaultOutput);
        String coreSite = params.get("core-site");
        int rows = Integer.parseInt(params.getOrDefault("rows", "300000"));
        int outputPartitions = Integer.parseInt(params.getOrDefault("output-partitions", "16"));
        boolean generate = Boolean.parseBoolean(params.getOrDefault("generate", "false"));
        boolean generateOnly = Boolean.parseBoolean(params.getOrDefault("generate-only", "false"));

        SparkSession spark = SparkSession.builder()
                .appName("banking-hive-sql-customer-daily-features")
                .enableHiveSupport()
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

        String rawTable = "banking_txn_raw_ext";
        spark.sql("DROP TABLE IF EXISTS " + rawTable);
        spark.sql(
                "CREATE TABLE " + rawTable + " (" +
                        "txn_id STRING, customer_id STRING, txn_epoch_ms BIGINT, amount DOUBLE, " +
                        "txn_type STRING, country STRING, channel STRING" +
                        ") USING csv OPTIONS (header 'true') LOCATION '" + input + "'");

        Dataset<Row> features = spark.sql(
                "WITH normalized AS ( " +
                        "SELECT customer_id, " +
                        "to_date(from_unixtime(txn_epoch_ms / 1000)) AS txn_day, " +
                        "CASE WHEN txn_type = 'DEBIT' THEN -amount ELSE amount END AS signed_amount, " +
                        "CASE WHEN amount >= 3000 THEN 1 ELSE 0 END AS large_txn, " +
                        "CASE WHEN country <> 'ES' THEN 1 ELSE 0 END AS cross_border_txn " +
                        "FROM " + rawTable + " " +
                        ") " +
                        "SELECT " +
                        "concat(customer_id, '|', date_format(txn_day, 'yyyy-MM-dd')) AS out_key, " +
                        "concat(" +
                        "'txn_count=', cast(count(*) AS string), " +
                        "',net_amount=', format_number(sum(signed_amount), 2), " +
                        "',large_txn_count=', cast(sum(large_txn) AS string), " +
                        "',cross_border_count=', cast(sum(cross_border_txn) AS string)" +
                        ") AS out_value " +
                        "FROM normalized " +
                        "GROUP BY customer_id, txn_day " +
                        "ORDER BY out_key");

        Dataset<String> lines = features.select(
                        concat(col("out_key"), lit("\t"), col("out_value")).alias("line"))
                .as(Encoders.STRING());

        try (FileSystem fs = outputPath.getFileSystem(hadoopConf)) {
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }
        }

        lines.repartition(outputPartitions).write().mode("overwrite").text(output);

        Dataset<String> sample = spark.read().textFile(output + "/part-*").limit(20);
        System.out.println("Sample output from " + output + ":");
        sample.collectAsList().forEach(line -> System.out.println("  " + line));

        spark.sql("DROP TABLE IF EXISTS " + rawTable);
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

            Random random = new Random(77L);
            long now = System.currentTimeMillis();
            long fourteenDaysMillis = 14L * 24L * 60L * 60L * 1000L;

            try (FSDataOutputStream out = fs.create(inputPath, true)) {
                out.write((CSV_HEADER + "\n").getBytes(StandardCharsets.UTF_8));
                for (int i = 1; i <= rows; i++) {
                    String txnId = String.format("HTXN%09d", i);
                    String customerId = String.format("CUST%06d", 1 + random.nextInt(45000));
                    long epochMs = now - Math.abs(random.nextLong() % fourteenDaysMillis);

                    double amount = random.nextDouble() * 2200.0;
                    if (random.nextDouble() < 0.04) {
                        amount += 3000.0 + random.nextDouble() * 6000.0;
                    }

                    String txnType = random.nextDouble() < 0.58 ? "DEBIT" : "CREDIT";
                    String country = COUNTRIES[random.nextInt(COUNTRIES.length)];
                    String channel = CHANNELS[random.nextInt(CHANNELS.length)];

                    String line = String.format(
                            "%s,%s,%d,%.2f,%s,%s,%s%n",
                            txnId, customerId, epochMs, amount, txnType, country, channel);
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
