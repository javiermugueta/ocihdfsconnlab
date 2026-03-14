import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

public class HDFSWriteExample {
    public static void main(String[] args) throws IOException {
        // Cambia estos valores según tu entorno
        String hdfsUri = "hdfs://localhost:9000";
        String destFile = "/user/test/escritura-hdfs.txt";
        String mensaje = "Hola mundo desde Java y HDFS!\n";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);

        Path path = new Path(destFile);
        if (fs.exists(path)) {
            fs.delete(path, true);
        }

        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(mensaje);
            System.out.println("Escritura completa en: " + destFile);
        }

        fs.close();
    }
}
