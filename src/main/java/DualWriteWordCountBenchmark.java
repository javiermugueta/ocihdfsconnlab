import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class DualWriteWordCountBenchmark {
    private static final String[] WORD_BANK = {
            "hadoop", "oci", "objectstorage", "java", "benchmark", "cluster",
            "contenedor", "podman", "wordcount", "datos", "archivo", "rendimiento"
    };

    public static void main(String[] args) throws IOException {
        Map<String, String> params = parseArgs(args);

        int sizeMb = Integer.parseInt(params.getOrDefault("size-mb", "20"));
        long targetBytes = sizeMb * 1024L * 1024L;
        String hdfsUri = params.getOrDefault("hdfs-uri", "hdfs://localhost:9000");
        String hdfsPathString = params.getOrDefault("hdfs-path", "/hdfscomp/benchmark-large.txt");
        String ociUri = params.getOrDefault("oci-uri", "oci://hdfscomp@axjdbahuj08e/hdfscomp/benchmark-large.txt");
        String coreSitePath = params.get("core-site");

        Configuration conf = new Configuration();
        if (coreSitePath != null && !coreSitePath.isBlank()) {
            conf.addResource(new Path(coreSitePath));
        }

        System.out.println("=== Benchmark Config ===");
        System.out.println("size-mb=" + sizeMb);
        System.out.println("hdfs-uri=" + hdfsUri);
        System.out.println("hdfs-path=" + hdfsPathString);
        System.out.println("oci-uri=" + ociUri);
        System.out.println("core-site=" + (coreSitePath == null ? "(classpath/default)" : coreSitePath));
        System.out.println("========================");

        Path hdfsPath = new Path(hdfsPathString);
        Path ociPath = new Path(ociUri);

        try (FileSystem hdfsFs = FileSystem.get(URI.create(hdfsUri), conf);
             FileSystem ociFs = FileSystem.get(URI.create(ociUri), conf)) {

            Path hdfsDir = new Path("/hdfscomp");
            if (!hdfsFs.exists(hdfsDir)) {
                hdfsFs.mkdirs(hdfsDir);
            }

            writeWithTiming("OCI write", ociFs, ociPath, targetBytes);
            writeWithTiming("HDFS write", hdfsFs, hdfsPath, targetBytes);

            countWithTiming("OCI wordcount", ociFs, ociPath);
            countWithTiming("HDFS wordcount", hdfsFs, hdfsPath);
        }
    }

    private static void writeWithTiming(String label, FileSystem fs, Path target, long targetBytes) throws IOException {
        if (fs.exists(target)) {
            fs.delete(target, false);
        }

        long start = System.nanoTime();
        long bytesWritten = writeLargeFile(fs, target, targetBytes);
        long elapsedNanos = System.nanoTime() - start;

        double seconds = elapsedNanos / 1_000_000_000.0;
        double mb = bytesWritten / (1024.0 * 1024.0);
        double mbps = seconds > 0 ? (mb / seconds) : 0;
        System.out.printf("%s: escrito %.2f MB en %.3f s (%.2f MB/s)%n", label, mb, seconds, mbps);
    }

    private static void countWithTiming(String label, FileSystem fs, Path target) throws IOException {
        long start = System.nanoTime();
        WordCountStats stats = countWords(fs, target);
        long elapsedNanos = System.nanoTime() - start;

        double seconds = elapsedNanos / 1_000_000_000.0;
        System.out.printf("%s: %d palabras totales, %d únicas en %.3f s%n",
                label, stats.totalWords, stats.uniqueWords, seconds);
    }

    private static long writeLargeFile(FileSystem fs, Path target, long targetBytes) throws IOException {
        Random random = new Random(42L);
        long bytesWritten = 0L;

        try (FSDataOutputStream out = fs.create(target, true)) {
            while (bytesWritten < targetBytes) {
                StringBuilder line = new StringBuilder();
                for (int i = 0; i < 80; i++) {
                    line.append(WORD_BANK[random.nextInt(WORD_BANK.length)]).append(' ');
                }
                line.append('\n');
                byte[] bytes = line.toString().getBytes(StandardCharsets.UTF_8);
                out.write(bytes);
                bytesWritten += bytes.length;
            }
        }

        return bytesWritten;
    }

    private static WordCountStats countWords(FileSystem fs, Path target) throws IOException {
        Map<String, Integer> counts = new HashMap<>();
        long total = 0L;

        try (FSDataInputStream in = fs.open(target);
             BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] tokens = line.toLowerCase().split("[^\\p{L}\\p{Nd}]+");
                for (String token : tokens) {
                    if (token.isEmpty()) {
                        continue;
                    }
                    counts.put(token, counts.getOrDefault(token, 0) + 1);
                    total++;
                }
            }
        }

        return new WordCountStats(total, counts.size());
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> params = new HashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                continue;
            }
            int sep = arg.indexOf('=');
            if (sep < 0) {
                continue;
            }
            String key = arg.substring(2, sep).trim();
            String value = arg.substring(sep + 1).trim();
            if (!key.isEmpty()) {
                params.put(key, value);
            }
        }
        return params;
    }

    private static final class WordCountStats {
        private final long totalWords;
        private final int uniqueWords;

        private WordCountStats(long totalWords, int uniqueWords) {
            this.totalWords = totalWords;
            this.uniqueWords = uniqueWords;
        }
    }
}
