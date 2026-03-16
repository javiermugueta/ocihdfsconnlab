import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class BankingRiskAggregationMapReduceHDFS {
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE;
    private static final String CSV_HEADER = "txn_id,account_id,txn_epoch_ms,amount,country,channel,merchant_category";
    private static final String[] COUNTRIES = {"ES", "ES", "ES", "ES", "FR", "DE", "GB", "US"};
    private static final String[] CHANNELS = {"POS", "ATM", "TRANSFER", "CARD_NOT_PRESENT"};
    private static final String[] CATEGORIES = {"GROCERY", "TRAVEL", "PAYMENT", "WITHDRAWAL", "ELECTRONICS"};

    public static class TxnStatsWritable implements Writable {
        private long txCount;
        private double totalAmount;
        private long highRiskCount;
        private long riskScoreSum;

        public TxnStatsWritable() {
        }

        public TxnStatsWritable(long txCount, double totalAmount, long highRiskCount, long riskScoreSum) {
            this.txCount = txCount;
            this.totalAmount = totalAmount;
            this.highRiskCount = highRiskCount;
            this.riskScoreSum = riskScoreSum;
        }

        public void add(TxnStatsWritable other) {
            this.txCount += other.txCount;
            this.totalAmount += other.totalAmount;
            this.highRiskCount += other.highRiskCount;
            this.riskScoreSum += other.riskScoreSum;
        }

        public long getTxCount() {
            return txCount;
        }

        public double getTotalAmount() {
            return totalAmount;
        }

        public long getHighRiskCount() {
            return highRiskCount;
        }

        public long getRiskScoreSum() {
            return riskScoreSum;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(txCount);
            out.writeDouble(totalAmount);
            out.writeLong(highRiskCount);
            out.writeLong(riskScoreSum);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            txCount = in.readLong();
            totalAmount = in.readDouble();
            highRiskCount = in.readLong();
            riskScoreSum = in.readLong();
        }
    }

    public static class BankingRiskMapper extends Mapper<LongWritable, Text, Text, TxnStatsWritable> {
        private final Text outKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isBlank() || line.startsWith("txn_id,")) {
                return;
            }

            String[] parts = line.split(",");
            if (parts.length < 7) {
                return;
            }

            String accountId = parts[1];
            long epochMs = Long.parseLong(parts[2]);
            double amount = Double.parseDouble(parts[3]);
            String country = parts[4];
            String channel = parts[5];

            LocalDate day = Instant.ofEpochMilli(epochMs).atZone(ZoneOffset.UTC).toLocalDate();
            int hour = Instant.ofEpochMilli(epochMs).atZone(ZoneOffset.UTC).getHour();

            long riskScore = computeRiskScore(amount, country, channel, hour);
            long highRisk = riskScore >= 4 ? 1L : 0L;

            outKey.set(accountId + "|" + DATE_FORMATTER.format(day));
            context.write(outKey, new TxnStatsWritable(1L, amount, highRisk, riskScore));
        }
    }

    public static class BankingRiskCombiner extends Reducer<Text, TxnStatsWritable, Text, TxnStatsWritable> {
        @Override
        protected void reduce(Text key, Iterable<TxnStatsWritable> values, Context context) throws IOException, InterruptedException {
            TxnStatsWritable aggregate = new TxnStatsWritable();
            for (TxnStatsWritable stat : values) {
                aggregate.add(stat);
            }
            context.write(key, aggregate);
        }
    }

    public static class BankingRiskReducer extends Reducer<Text, TxnStatsWritable, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<TxnStatsWritable> values, Context context) throws IOException, InterruptedException {
            long txCount = 0L;
            long highRiskCount = 0L;
            long riskScoreSum = 0L;
            double totalAmount = 0.0;

            for (TxnStatsWritable stat : values) {
                txCount += stat.getTxCount();
                highRiskCount += stat.getHighRiskCount();
                riskScoreSum += stat.getRiskScoreSum();
                totalAmount += stat.getTotalAmount();
            }

            double avgAmount = txCount == 0 ? 0.0 : totalAmount / txCount;
            double highRiskRatio = txCount == 0 ? 0.0 : (double) highRiskCount / txCount;

            outValue.set(String.format(
                    "tx_count=%d,total_amount=%.2f,avg_amount=%.2f,high_risk_count=%d,high_risk_ratio=%.4f,risk_score_sum=%d",
                    txCount, totalAmount, avgAmount, highRiskCount, highRiskRatio, riskScoreSum));
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);
        String profile = params.getOrDefault("profile", "legacy");
        boolean legacyProfile = "legacy".equalsIgnoreCase(profile);
        boolean ociProfile = "oci".equalsIgnoreCase(profile);

        LocalDate runDate = LocalDate.parse(
                params.getOrDefault("run-date", DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC))),
                DATE_FORMATTER);

        String ociBucket = params.getOrDefault("oci-bucket", "your-bucket");
        String ociNamespace = params.getOrDefault("oci-namespace", "your-namespace");
        String ociPrefix = params.getOrDefault("oci-prefix", "banking/risk");

        int rows = Integer.parseInt(params.getOrDefault("rows", legacyProfile ? "500000" : "250000"));
        String defaultInput;
        String defaultOutput;
        if (legacyProfile) {
            defaultInput = "hdfs://localhost:9000/data/landing/banking/transactions/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv";
            defaultOutput = "hdfs://localhost:9000/data/warehouse/risk/account_daily/dt=" + DATE_FORMATTER.format(runDate);
        } else if (ociProfile) {
            defaultInput = "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/input/dt=" + DATE_FORMATTER.format(runDate) + "/transactions.csv";
            defaultOutput = "oci://" + ociBucket + "@" + ociNamespace + "/" + ociPrefix + "/output/account_daily/dt=" + DATE_FORMATTER.format(runDate);
        } else {
            defaultInput = "/banking/risk/input/transactions.csv";
            defaultOutput = "/banking/risk/output/daily-risk";
        }
        String input = params.getOrDefault("input", defaultInput);
        String output = params.getOrDefault("output", defaultOutput);
        String framework = params.getOrDefault("framework", (legacyProfile || ociProfile) ? "yarn" : "local");
        String queue = params.getOrDefault("queue", "default");
        String coreSitePath = params.get("core-site");
        String jobJar = params.get("job-jar");
        boolean generateData = Boolean.parseBoolean(params.getOrDefault("generate", "true"));
        boolean generateOnly = Boolean.parseBoolean(params.getOrDefault("generate-only", "false"));

        if (ociProfile && ("your-bucket".equals(ociBucket) || "your-namespace".equals(ociNamespace))) {
            throw new IllegalArgumentException("OCI profile requires --oci-bucket and --oci-namespace with real values");
        }

        Configuration conf = new Configuration();
        if (coreSitePath != null && !coreSitePath.isBlank()) {
            conf.addResource(new Path(coreSitePath));
        }
        if ("local".equalsIgnoreCase(framework)) {
            conf.set("mapreduce.framework.name", "local");
            conf.set("mapreduce.jobtracker.address", "local");
        } else if ("yarn".equalsIgnoreCase(framework)) {
            conf.set("mapreduce.framework.name", "yarn");
            conf.set("yarn.resourcemanager.hostname", "localhost");
            conf.set("mapreduce.job.queuename", queue);
            conf.set("mapreduce.job.user.classpath.first", "true");
            if (ociProfile) {
                conf.set("yarn.app.mapreduce.am.webapp.enabled", "false");
            }
            String jvmOpens = "--add-opens=java.base/java.lang=ALL-UNNAMED";
            String runtimeDelegate = "-Djavax.ws.rs.ext.RuntimeDelegate=org.glassfish.jersey.internal.RuntimeDelegateImpl";
            conf.set("yarn.app.mapreduce.am.command-opts", jvmOpens + " " + runtimeDelegate + " -Xmx1024m");
            conf.set("mapreduce.map.java.opts", jvmOpens + " " + runtimeDelegate + " -Xmx1024m");
            conf.set("mapreduce.reduce.java.opts", jvmOpens + " " + runtimeDelegate + " -Xmx1024m");
            conf.set("yarn.app.mapreduce.am.env", "HADOOP_MAPRED_HOME=/opt/hadoop,HADOOP_CLASSPATH=/tmp/lib/*");
            conf.set("mapreduce.map.env", "HADOOP_MAPRED_HOME=/opt/hadoop,HADOOP_CLASSPATH=/tmp/lib/*");
            conf.set("mapreduce.reduce.env", "HADOOP_MAPRED_HOME=/opt/hadoop,HADOOP_CLASSPATH=/tmp/lib/*");
            String appClasspath;
            if (ociProfile) {
                appClasspath =
                        "/tmp/lib/*,"
                                + "$PWD/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/common/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/hdfs/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/yarn/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/yarn/lib/*";
            } else {
                appClasspath =
                        "/tmp/lib/*,"
                                + "$PWD/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/common/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/common/lib/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/hdfs/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/hdfs/lib/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/yarn/*,"
                                + "$HADOOP_MAPRED_HOME/share/hadoop/yarn/lib/*";
            }
            conf.set("mapreduce.application.classpath", appClasspath);
        }

        Path inputPath = new Path(input);
        Path outputPath = new Path(output);

        if (generateData) {
            generateSyntheticDataset(conf, inputPath, rows);
            if (generateOnly) {
                System.out.println("Data generation completed at " + inputPath + " (generate-only=true)");
                return;
            }
        }

        Job job = Job.getInstance(conf, "banking-daily-risk-aggregation");
        if (jobJar != null && !jobJar.isBlank()) {
            job.setJar(jobJar);
        } else {
            job.setJarByClass(BankingRiskAggregationMapReduceHDFS.class);
        }
        job.setInputFormatClass(TextInputFormat.class);

        FileInputFormat.setInputPaths(job, inputPath);
        try (FileSystem fs = outputPath.getFileSystem(conf)) {
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }
        }
        FileOutputFormat.setOutputPath(job, outputPath);

        job.setMapperClass(BankingRiskMapper.class);
        job.setCombinerClass(BankingRiskCombiner.class);
        job.setReducerClass(BankingRiskReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(TxnStatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);

        boolean ok = job.waitForCompletion(true);
        if (!ok) {
            throw new IllegalStateException("MapReduce job failed for banking daily risk aggregation");
        }

        printSampleOutput(conf, outputPath, 25);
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

    private static long computeRiskScore(double amount, String country, String channel, int hour) {
        long score = 0L;
        if (amount >= 5000.0) {
            score += 3L;
        }
        if (!"ES".equals(country)) {
            score += 2L;
        }
        if ("CARD_NOT_PRESENT".equals(channel)) {
            score += 1L;
        }
        if (hour < 6) {
            score += 1L;
        }
        return score;
    }

    private static void printSampleOutput(Configuration conf, Path outputPath, int maxLines) throws IOException {
        try (FileSystem fs = outputPath.getFileSystem(conf)) {
            FileStatus[] files = fs.listStatus(outputPath);
            Path part = null;
            for (FileStatus status : files) {
                if (status.getPath().getName().startsWith("part-")) {
                    part = status.getPath();
                    break;
                }
            }
            if (part == null) {
                System.out.println("No part-* output found in " + outputPath);
                return;
            }

            System.out.println("Sample output from " + part + ":");
            int printed = 0;
            try (FSDataInputStream in = fs.open(part);
                 BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null && printed < maxLines) {
                    System.out.println("  " + line);
                    printed++;
                }
            }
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
