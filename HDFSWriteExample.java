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

        // DEBUG extra: Mostrar todos los archivos en /mylake antes de escribir
        System.out.println("DEBUG: Archivos en /mylake antes de escribir:");
        try {
            FileStatus[] statusList = fs.listStatus(new Path("/mylake"));
            for (FileStatus status : statusList) {
                System.out.println(" - " + status.getPath() + " size=" + status.getLen());
            }
        } catch (Exception e) {
            System.out.println("DEBUG: No se pudo listar /mylake aún (puede ser normal si no existe): " + e.getMessage());
        }

        // Crear /mylake si no existe
        Path dir = new Path("/mylake");
        if (!fs.exists(dir)) {
            fs.mkdirs(dir);
            System.out.println("DEBUG: Directorio /mylake creado");
        }

        // Limpiar ficheros residuales, incluído prueba.txt (si existe)
        Path extraFile = new Path("/mylake/prueba.txt");
        if (fs.exists(extraFile)) {
            fs.delete(extraFile, true);
            System.out.println("DEBUG: Se eliminó el archivo fantasma: /mylake/prueba.txt");
        }

        // Elimina archivo si ya existe
        if (fs.exists(path)) {
            fs.delete(path, true);
            System.out.println("DEBUG: Se eliminó el archivo antiguo: " + destFile);
        }

        // Escribir archivo
        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(mensaje);
            System.out.println("Escritura completa en: " + destFile);
        }

        // DEBUG extra: Mostrar archivos en /mylake después de escribir
        System.out.println("DEBUG: Archivos en /mylake después de escribir:");
        try {
            FileStatus[] statusList = fs.listStatus(new Path("/mylake"));
            for (FileStatus status : statusList) {
                System.out.println(" - " + status.getPath() + " size=" + status.getLen());
            }
        } catch (Exception e) {
            System.out.println("DEBUG: Error listando /mylake después de escribir: " + e.getMessage());
        }

        fs.close();
    }
}
