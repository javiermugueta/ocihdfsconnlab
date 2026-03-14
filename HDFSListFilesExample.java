import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

public class HDFSListFilesExample {
    public static void main(String[] args) throws IOException {
        // Cambia estos valores segun tu entorno
        String hdfsUri = "hdfs://localhost:9000";
        String dirPath = "/mylake";

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(URI.create(hdfsUri), conf);

        Path dir = new Path(dirPath);

        if (!fs.exists(dir)) {
            System.out.println("El directorio " + dirPath + " no existe en HDFS.");
            fs.close();
            return;
        }

        System.out.println("Archivos en " + dirPath + ":");
        FileStatus[] files = fs.listStatus(dir);
        for (FileStatus file : files) {
            System.out.println(
                " - " + file.getPath().getName() +
                " | tamaño: " + file.getLen() +
                " | propietario: " + file.getOwner() +
                " | modificado: " + new java.util.Date(file.getModificationTime())
            );
        }

        fs.close();
    }
}
