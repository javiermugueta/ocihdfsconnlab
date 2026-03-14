import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;

import java.io.IOException;
import java.net.URI;

public class HDFSWriteExample {
    public static void main(String[] args) throws IOException {
        // Cambia estos valores según tu entorno
        String hdfsUri = "hdfs://localhost:9000";
        String destFile = "/mylake/escritura-hdfs.txt";
        String mensaje = "Hola mundo desde Java y HDFS!\n";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);

        Path dir = new Path("/mylake");
        Path path = new Path(destFile);

        // Crear directorio base si no existe (sin borrar contenido previo).
        if (!fs.exists(dir)) {
            fs.mkdirs(dir);
            System.out.println("DEBUG: Directorio /mylake creado");
        }

        // Borrar solo el archivo de destino si ya existe.
        if (fs.exists(path)) {
            fs.delete(path, false);
            System.out.println("DEBUG: Se eliminó el archivo previo " + destFile);
        }

        // Escribir archivo
        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(mensaje);
            System.out.println("Escritura completa en: " + destFile);
        }

        // Mostrar archivos en /mylake después de escribir
        System.out.println("Archivos en /mylake tras escribir:");
        try {
            FileStatus[] statusList = fs.listStatus(dir);
            for (FileStatus status : statusList) {
                System.out.println(" - " + status.getPath() + " size=" + status.getLen());
                if (status.getLen() > 0) {
                    try (FSDataInputStream in = fs.open(status.getPath())) {
                        System.out.print("  Contenido: ");
                        byte[] b = new byte[(int) status.getLen()];
                        in.readFully(0, b);
                        System.out.write(b);
                        System.out.println();
                    }
                }
            }
        } catch (Exception e) {
            System.out.println("ERROR al listar /mylake: " + e.getMessage());
        }

        fs.close();
    }
}
