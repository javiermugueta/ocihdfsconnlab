import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

/**
 * Este ejemplo escribe (o sobrescribe) un archivo en un bucket de Oracle Object Storage usando el conector HDFS de OCI.
 * Requiere que el conector oci-hdfs-connector y dependencias estén en el CLASSPATH y
 * que core-site.xml esté configurado correctamente (ver documentación oficial OCI HDFS Connector).
 *
 * Variables a adaptar: bucketName, nameSpace. El fichero core-site.xml debe configurar credenciales y endpoint.
 */
public class HDFSWriteOCIExample {
    public static void main(String[] args) throws IOException {
        // Reemplaza estos valores con los tuyos
        String bucketName = "MyBucket";
        String namespace = "MyNamespace";
        String ociUri = "oci://" + bucketName + "@" + namespace + "/";
        String destFile = ociUri + "ejemplo-oci.txt";
        String mensaje = "Este es un ejemplo de subida a Oracle Object Storage via HDFS connector.\n";

        // La configuración debería cargar core-site.xml (con fs.oci.*) desde el CLASSPATH o ruta por defecto
        Configuration conf = new Configuration();

        // Para logs de depuración en la consola (si usas slf4j-simple)
        System.setProperty("org.slf4j.simpleLogger.logFile", "System.out");
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "debug");

        FileSystem fs = FileSystem.get(URI.create(ociUri), conf);

        Path path = new Path(destFile);

        // Borra el archivo si ya existe
        if (fs.exists(path)) {
            fs.delete(path, true);
            System.out.println("DEBUG: Borrado archivo previo: " + destFile);
        }

        // Crea archivo nuevo en el bucket OCI
        try (FSDataOutputStream output = fs.create(path)) {
            output.writeBytes(mensaje);
            System.out.println("Archivo escrito correctamente: " + destFile);
        }

        // Lista archivos en el bucket
        System.out.println("Archivos en bucket OCI tras escribir:");
        FileStatus[] statusList = fs.listStatus(new Path(ociUri));
        for (FileStatus status : statusList) {
            System.out.println(" - " + status.getPath() + " tamaño=" + status.getLen());
        }

        fs.close();
    }
}
