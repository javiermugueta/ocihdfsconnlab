import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.StringTokenizer;

public class HDFSWordCountExample {
    public static void main(String[] args) throws IOException {
        // Valores de entrada
        String hdfsUri = "hdfs://localhost:9000";
        String inputFile = "/mylake/largefile.txt";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);
        Path path = new Path(inputFile);

        // Generar un texto grande con palabras aleatorias y escribirlo a HDFS
        StringBuilder largeText = new StringBuilder();
        Random random = new Random();
        String[] words = {"hola", "mundo", "java", "hadoop", "palabra", "conteo", "ejemplo", "programa", "codigo", "texto"};

        int numWords = 100000; // Número de palabras para hacer el texto grande
        for (int i = 0; i < numWords; i++) {
            largeText.append(words[random.nextInt(words.length)]).append(" ");
        }

        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(largeText.toString());
        }

        // Ahora leer el archivo y contar palabras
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
