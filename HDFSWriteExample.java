import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileStatus;

import java.io.IOException;
import java.net.URI;

public class HDFSWriteExample {
    public static void main(String[] args) throws IOException {
        // Cambia estos valores segun tu entorno
        String hdfsUri = "hdfs://localhost:9000";
        String destFile = "/mylake/escritura-hdfs.txt";
        String mensaje = "Hola mundo desde Java y HDFS!\n";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);

        Path path = new Path(destFile);

        // Limpiar completamente el directorio /mylake y asegurarse que el archivo anterior no existe

        Path dir = new Path("/mylake");

        // Borra /mylake y todo su contenido si existe
        if (fs.exists(dir)) {
            fs.delete(dir, true);
            System.out.println("DEBUG: Se eliminó el directorio /mylake COMPLETO");
        }
        // Lo recreamos
        fs.mkdirs(dir);
        System.out.println("DEBUG: Directorio /mylake creado (vacío)");

        // Ahora el path destino seguro no existe, creamos
        Path path = new Path(destFile);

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
            }
        } catch (Exception e) {
            System.out.println("ERROR al listar /mylake: " + e.getMessage());
        }

        fs.close();
    }
}
