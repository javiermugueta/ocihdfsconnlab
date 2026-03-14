import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

public class HDFSWriteExample {
    public static void main(String[] args) throws IOException {
        // Cambia estos valores segun tu entorno
        String hdfsUri = "hdfs://localhost:9000";
        // DEBUG: crea también un archivo /mylake/prueba.txt con contenido fijo para comprobar visibilidad y permisos
        String destFile = "/mylake/escritura-hdfs.txt";
        String extraFile = "/mylake/prueba.txt";
        String mensaje = "Hola mundo desde Java y HDFS!\n";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);

        Path path = new Path(destFile);
        Path extraPath = new Path(extraFile);

        // DEBUG: Crear /mylake si no existe
        Path dir = new Path("/mylake");
        if (!fs.exists(dir)) {
            fs.mkdirs(dir);
            System.out.println("DEBUG: Directorio /mylake creado");
        }

        // Elimina archivos si ya existen
        if (fs.exists(path)) {
            fs.delete(path, true);
        }
        if (fs.exists(extraPath)) {
            fs.delete(extraPath, true);
        }

        // Escribir ambos archivos
        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(mensaje);
            System.out.println("Escritura completa en: " + destFile);
        }

        try (FSDataOutputStream output = fs.create(extraPath)) {
            output.writeBytes("Fichero extra visible\n");
            System.out.println("DEBUG: Escritura completa en: " + extraFile);
        }

        fs.close();
    }
}
