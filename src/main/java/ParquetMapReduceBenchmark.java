import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleInputFormat;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class ParquetMapReduceBenchmark {
    private static final MessageType PARQUET_SCHEMA = MessageTypeParser.parseMessageType(
            "message event_record { "
                    + "required int64 id; "
                    + "required int64 event_ts; "
                    + "required binary city (UTF8); "
                    + "required binary category (UTF8); "
                    + "required double amount; "
                    + "}"
    );

    private static final String[] CITIES = {"Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao"};
    private static final String[] CATEGORIES = {"tech", "retail", "finance", "travel", "media"};

    public enum BenchmarkCounters {
        TOTAL_ROWS
    }

    public static class CategoryCountMapper extends Mapper<Void, Group, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text outKey = new Text();

        @Override
        protected void map(Void key, Group value, Context context) throws IOException, InterruptedException {
            String category = value.getString("category", 0);
            outKey.set(category);
            context.write(outKey, ONE);
            context.getCounter(BenchmarkCounters.TOTAL_ROWS).increment(1);
        }
    }

    public static class SumReducer extends Reducer<Text, IntWritable, Text, LongWritable> {
        private final LongWritable outValue = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            long sum = 0L;
            for (IntWritable value : values) {
                sum += value.get();
            }
            outValue.set(sum);
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);

        int rows = Integer.parseInt(params.getOrDefault("rows", "10000"));
        String coreSitePath = params.get("core-site");
        String framework = params.getOrDefault("framework", "local");
        boolean runHdfs = Boolean.parseBoolean(params.getOrDefault("run-hdfs", "true"));
        boolean runOci = Boolean.parseBoolean(params.getOrDefault("run-oci", "true"));

        String hdfsInput = params.getOrDefault("hdfs-input", "/hdfscomp/parquet-benchmark/input/events.parquet");
        String hdfsOutput = params.getOrDefault("hdfs-output", "/hdfscomp/parquet-benchmark/output-hdfs");

        String ociInput = params.getOrDefault("oci-input", "oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/input/events.parquet");
        String ociOutput = params.getOrDefault("oci-output", "oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/output-oci");

        Configuration conf = new Configuration();
        if (coreSitePath != null && !coreSitePath.isBlank()) {
            conf.addResource(new Path(coreSitePath));
        }
        if ("local".equalsIgnoreCase(framework)) {
            conf.set("mapreduce.framework.name", "local");
            conf.set("mapreduce.jobtracker.address", "local");
        }

        System.out.println("=== Parquet MapReduce Dual Benchmark ===");
        System.out.println("rows=" + rows);
        System.out.println("framework=" + conf.get("mapreduce.framework.name", "unset"));
        System.out.println("run-hdfs=" + runHdfs + " | run-oci=" + runOci);
        System.out.println("core-site=" + (coreSitePath == null ? "(classpath/default)" : coreSitePath));
        System.out.println("========================================");

        if (runHdfs) {
            executeSingleBenchmark(conf, "HDFS", new Path(hdfsInput), new Path(hdfsOutput), rows);
        }

        if (runOci) {
            executeSingleBenchmark(conf, "OCI", new Path(ociInput), new Path(ociOutput), rows);
        }
    }

    private static void executeSingleBenchmark(Configuration conf, String label, Path inputPath, Path outputPath, int rows) throws Exception {
        System.out.println();
        System.out.println(">>> " + label + " <<<");
        System.out.println("input=" + inputPath);
        System.out.println("output=" + outputPath);

        long genStart = System.nanoTime();
        generateParquet(conf, inputPath, rows);
        long genNanos = System.nanoTime() - genStart;

        long mrStart = System.nanoTime();
        Job job = runMapReduce(conf, inputPath, outputPath, label);
        long mrNanos = System.nanoTime() - mrStart;

        if (!job.isSuccessful()) {
            throw new IllegalStateException("Job MapReduce falló para " + label);
        }

        Counter rowsCounter = job.getCounters().findCounter(BenchmarkCounters.TOTAL_ROWS);
        System.out.printf("%s Parquet generation: %.3f s%n", label, genNanos / 1_000_000_000.0);
        System.out.printf("%s MapReduce execution: %.3f s%n", label, mrNanos / 1_000_000_000.0);
        System.out.println(label + " rows processed (counter): " + rowsCounter.getValue());
        printOutputSummary(conf, outputPath, label);
    }

    private static void generateParquet(Configuration conf, Path inputPath, int rows) throws IOException {
        try (FileSystem fs = inputPath.getFileSystem(conf)) {
            Path parent = inputPath.getParent();
            if (parent != null && !fs.exists(parent)) {
                fs.mkdirs(parent);
            }
            if (fs.exists(inputPath)) {
                fs.delete(inputPath, false);
            }
        }

        GroupWriteSupport.setSchema(PARQUET_SCHEMA, conf);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(PARQUET_SCHEMA);
        Random random = new Random(7L);
        long now = System.currentTimeMillis();

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(inputPath)
                .withConf(conf)
                .withType(PARQUET_SCHEMA)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .build()) {
            for (int i = 0; i < rows; i++) {
                Group group = groupFactory.newGroup()
                        .append("id", (long) i + 1)
                        .append("event_ts", now - random.nextInt(1_000_000))
                        .append("city", CITIES[random.nextInt(CITIES.length)])
                        .append("category", CATEGORIES[random.nextInt(CATEGORIES.length)])
                        .append("amount", 10.0 + (random.nextDouble() * 990.0));
                writer.write(group);
            }
        }
    }

    private static Job runMapReduce(Configuration conf, Path inputPath, Path outputPath, String label) throws Exception {
        try (FileSystem fs = outputPath.getFileSystem(conf)) {
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }
        }

        Job job = Job.getInstance(conf, "parquet-category-count-" + label.toLowerCase());
        job.setJarByClass(ParquetMapReduceBenchmark.class);

        GroupWriteSupport.setSchema(PARQUET_SCHEMA, job.getConfiguration());
        job.setInputFormatClass(ExampleInputFormat.class);
        ExampleInputFormat.setInputPaths(job, inputPath);
        job.getConfiguration().set(GroupReadSupport.PARQUET_READ_SCHEMA, PARQUET_SCHEMA.toString());

        job.setMapperClass(CategoryCountMapper.class);
        job.setReducerClass(SumReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        job.setNumReduceTasks(1);

        FileOutputFormat.setOutputPath(job, outputPath);
        job.waitForCompletion(true);
        return job;
    }

    private static void printOutputSummary(Configuration conf, Path outputPath, String label) throws IOException {
        try (FileSystem fs = outputPath.getFileSystem(conf)) {
            System.out.println(label + " output files:");
            FileStatus[] files = fs.listStatus(outputPath);
            for (FileStatus file : files) {
                System.out.println(" - " + file.getPath().getName() + " size=" + file.getLen());
            }

            Path partFile = null;
            for (FileStatus file : files) {
                String name = file.getPath().getName();
                if (name.startsWith("part-")) {
                    partFile = file.getPath();
                    break;
                }
            }

            if (partFile == null) {
                System.out.println("No se encontró archivo part-* de salida para " + label);
                return;
            }

            System.out.println(label + " category counts:");
            try (FSDataInputStream in = fs.open(partFile);
                 BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    System.out.println("  " + line);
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
