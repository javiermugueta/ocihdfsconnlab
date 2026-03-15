import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

public class IcebergBenchmark {
    private static final String[] CITIES = {"Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao"};
    private static final String[] CATEGORIES = {"tech", "retail", "finance", "travel", "media"};

    private static final Schema TABLE_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "event_ts", Types.LongType.get()),
            Types.NestedField.required(3, "city", Types.StringType.get()),
            Types.NestedField.required(4, "category", Types.StringType.get()),
            Types.NestedField.required(5, "amount", Types.DoubleType.get())
    );

    private static final PartitionSpec SPEC = PartitionSpec.unpartitioned();

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);

        int rows = Integer.parseInt(params.getOrDefault("rows", "10000"));
        boolean runHdfs = Boolean.parseBoolean(params.getOrDefault("run-hdfs", "true"));
        boolean runOci = Boolean.parseBoolean(params.getOrDefault("run-oci", "true"));
        boolean runTrino = Boolean.parseBoolean(params.getOrDefault("run-trino", "true"));
        String coreSitePath = params.get("core-site");

        String hdfsTable = params.getOrDefault("hdfs-table", "hdfs://localhost:9000/hdfscomp/iceberg-benchmark/hdfs_table");
        String ociTable = params.getOrDefault("oci-table", "oci://hdfscomp@axjdbahuj08e/hdfscomp/iceberg-benchmark/oci_table");
        String trinoUrl = params.getOrDefault("trino-url", "jdbc:trino://localhost:8080/iceberg/db");
        String trinoTable = params.getOrDefault("trino-table", "iceberg_benchmark_trino");
        String trinoUser = params.getOrDefault("trino-user", "benchmark");

        Configuration conf = new Configuration();
        if (coreSitePath != null && !coreSitePath.isBlank()) {
            conf.addResource(new Path(coreSitePath));
        }

        System.out.println("=== Iceberg Dual Benchmark ===");
        System.out.println("rows=" + rows);
        System.out.println("run-hdfs=" + runHdfs + " | run-oci=" + runOci + " | run-trino=" + runTrino);
        System.out.println("core-site=" + (coreSitePath == null ? "(classpath/default)" : coreSitePath));
        System.out.println("==============================");

        if (runHdfs) {
            runSingleBenchmark("HDFS", conf, hdfsTable, rows);
        }

        if (runOci) {
            runSingleBenchmark("OCI", conf, ociTable, rows);
        }

        if (runTrino) {
            runTrinoBenchmark(trinoUrl, trinoUser, trinoTable, rows);
        }
    }

    private static void runSingleBenchmark(String label, Configuration baseConf, String tableLocation, int rows) throws Exception {
        Configuration conf = new Configuration(baseConf);
        HadoopTables tables = new HadoopTables(conf);

        cleanupTableLocation(conf, tableLocation);

        long writeStart = System.nanoTime();
        Table table = tables.create(TABLE_SCHEMA, SPEC, tableLocation);

        long seed = 100L;
        String dataPath = tableLocation + "/data/file-" + System.currentTimeMillis() + ".parquet";
        DataFile dataFile = writeDataFile(table, rows, seed, dataPath);
        AppendFiles append = table.newAppend();
        append.appendFile(dataFile);
        append.commit();
        long writeNanos = System.nanoTime() - writeStart;

        long readStart = System.nanoTime();
        Map<String, Long> counts = countByCategory(table);
        long readNanos = System.nanoTime() - readStart;

        System.out.println();
        System.out.println(">>> " + label + " <<<");
        System.out.println("table=" + tableLocation);
        System.out.printf("%s write+commit: %.3f s%n", label, writeNanos / 1_000_000_000.0);
        System.out.printf("%s read+aggregate: %.3f s%n", label, readNanos / 1_000_000_000.0);
        System.out.println(label + " category counts:");
        for (Map.Entry<String, Long> entry : counts.entrySet()) {
            System.out.println("  " + entry.getKey() + "\t" + entry.getValue());
        }
    }

    private static DataFile writeDataFile(Table table, int rows, long seed, String dataFilePath) throws IOException {
        Random random = new Random(seed);
        long now = System.currentTimeMillis();
        GenericRecord template = GenericRecord.create(table.schema());
        OutputFile outputFile = table.io().newOutputFile(dataFilePath);
        GenericAppenderFactory appenderFactory = new GenericAppenderFactory(table.schema(), table.spec());

        FileAppender<Record> appender = appenderFactory.newAppender(outputFile, FileFormat.PARQUET);
        try {
            for (int i = 0; i < rows; i++) {
                Record record = template.copy();
                record.set(0, (long) i + 1);
                record.set(1, now - random.nextInt(1_000_000));
                record.set(2, CITIES[random.nextInt(CITIES.length)]);
                record.set(3, CATEGORIES[random.nextInt(CATEGORIES.length)]);
                record.set(4, 10.0 + (random.nextDouble() * 990.0));
                appender.add(record);
            }
        } finally {
            appender.close();
        }

        Metrics metrics = appender.metrics();
        long fileSize = appender.length();

        return DataFiles.builder(table.spec())
                .withPath(outputFile.location())
                .withFormat(FileFormat.PARQUET)
                .withRecordCount(rows)
                .withFileSizeInBytes(fileSize)
                .withMetrics(metrics)
                .build();
    }

    private static Map<String, Long> countByCategory(Table table) {
        Map<String, Long> counts = new HashMap<>();
        for (Record record : IcebergGenerics.read(table).build()) {
            Object byName = record.getField("category");
            Object byPos = record.get(3);
            Object raw = byName != null ? byName : byPos;
            String category = raw == null ? "(null)" : String.valueOf(raw);
            counts.put(category, counts.getOrDefault(category, 0L) + 1L);
        }
        return counts;
    }

    private static void runTrinoBenchmark(String trinoUrl, String trinoUser, String tableName, int rows) throws Exception {
        String fullTable = "db." + tableName;
        int chunkSize = 10000;
        int blocks = (rows + chunkSize - 1) / chunkSize;

        long writeStart = System.nanoTime();
        try (Connection conn = DriverManager.getConnection(trinoUrl, trinoUser, null);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE SCHEMA IF NOT EXISTS db");
            stmt.execute("DROP TABLE IF EXISTS " + fullTable);
            stmt.execute(
                    "CREATE TABLE " + fullTable + " ("
                            + "id BIGINT, "
                            + "event_ts BIGINT, "
                            + "city VARCHAR, "
                            + "category VARCHAR, "
                            + "amount DOUBLE"
                            + ")"
            );

            // Inserta N filas sintéticas usando SQL nativo de Trino.
            stmt.execute(
                    "INSERT INTO " + fullTable + " "
                            + "SELECT "
                            + "n AS id, "
                            + "to_unixtime(current_timestamp) * 1000 - (n % 1000000) AS event_ts, "
                            + "CASE n % 5 "
                            + "  WHEN 0 THEN 'Madrid' "
                            + "  WHEN 1 THEN 'Barcelona' "
                            + "  WHEN 2 THEN 'Valencia' "
                            + "  WHEN 3 THEN 'Sevilla' "
                            + "  ELSE 'Bilbao' "
                            + "END AS city, "
                            + "CASE n % 5 "
                            + "  WHEN 0 THEN 'tech' "
                            + "  WHEN 1 THEN 'retail' "
                            + "  WHEN 2 THEN 'finance' "
                            + "  WHEN 3 THEN 'travel' "
                            + "  ELSE 'media' "
                            + "END AS category, "
                            + "10.0 + (n % 990) AS amount "
                            + "FROM ("
                            + "  SELECT ((b - 1) * " + chunkSize + ") + s AS n "
                            + "  FROM UNNEST(sequence(1, " + blocks + ")) AS bb(b) "
                            + "  CROSS JOIN UNNEST(sequence(1, " + chunkSize + ")) AS ss(s)"
                            + ") t "
                            + "WHERE n <= " + rows
            );
        }
        long writeNanos = System.nanoTime() - writeStart;

        long readStart = System.nanoTime();
        List<String> lines = new ArrayList<>();
        long totalRows = 0L;
        try (Connection conn = DriverManager.getConnection(trinoUrl, trinoUser, null);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT category, COUNT(*) AS cnt FROM " + fullTable + " GROUP BY 1 ORDER BY 1"
             )) {
            while (rs.next()) {
                lines.add(rs.getString("category") + "\t" + rs.getLong("cnt"));
                totalRows += rs.getLong("cnt");
            }
        }
        long readNanos = System.nanoTime() - readStart;

        System.out.println();
        System.out.println(">>> TRINO (Iceberg catalog) <<<");
        System.out.println("jdbc-url=" + trinoUrl);
        System.out.println("table=" + fullTable);
        System.out.printf("TRINO write+insert: %.3f s%n", writeNanos / 1_000_000_000.0);
        System.out.printf("TRINO read+aggregate: %.3f s%n", readNanos / 1_000_000_000.0);
        System.out.println("TRINO rows processed: " + totalRows);
        System.out.println("TRINO category counts:");
        for (String line : lines) {
            System.out.println("  " + line);
        }
    }

    private static void cleanupTableLocation(Configuration conf, String tableLocation) throws IOException {
        FileSystem fs = FileSystem.get(URI.create(tableLocation), conf);
        Path path = new Path(tableLocation);
        if (fs.exists(path)) {
            fs.delete(path, true);
        }
        fs.close();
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
