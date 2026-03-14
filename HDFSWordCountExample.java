import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;

public class HDFSWordCountExample {
    public static void main(String[] args) throws IOException {
        // Valores de entrada
        String hdfsUri = "hdfs://localhost:9000";
        String inputFile = "/mylake/escritura-hdfs.txt";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);
        Path path = new Path(inputFile);

        if (!fs.exists(path)) {
            System.out.println("El archivo " + inputFile + " no existe en HDFS.");
            fs.close();
            return;
        }

        // Abrir archivo y contar palabras
        HashMap<String, Integer> wordCounts = new HashMap<>();

        try (FSDataInputStream input = fs.open(path);
             BufferedReader reader = new BufferedReader(new InputStreamReader(input))) {
            String line;
            while ((line = reader.readLine()) != null) {
                StringTokenizer tokenizer = new StringTokenizer(line, " \t\n\r\f,.:;?!¡¿'\"()[]{}<>-—");
                while (tokenizer.hasMoreTokens()) {
                    String word = tokenizer.nextToken().toLowerCase();
                    wordCounts.put(word, wordCounts.getOrDefault(word, 0) + 1);
                }
            }
        }

        fs.close();

        // Mostrar resultados
        System.out.println("Conteo de palabras en " + inputFile + ":");
        for (Map.Entry<String, Integer> e : wordCounts.entrySet()) {
            System.out.println("  " + e.getKey() + ": " + e.getValue());
        }
    }
}
