import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

/**
 * Este ejemplo escribe (o sobrescribe) un archivo en un bucket de Oracle Object Storage usando el conector HDFS de OCI.
 * 
 * REQUISITOS:
 * - Añade el jar `oci-hdfs-connector` Y dependencias al classpath de compilación y ejecución.
 * - Crea un fichero core-site.xml (ver core-site.xml.example incluido) con los datos reales de autenticación.
 * - Coloca ese core-site.xml en el classpath o pasa explícitamente la ruta usando:
 *
 *   Configuration conf = new Configuration();
 *   conf.addResource(new Path("/RUTA/A/TU/core-site.xml"));
 *
 * - Sustituye MyBucket y MyNamespace por los tuyos reales.
 */
public class HDFSWriteOCIExample {
    public static void main(String[] args) throws IOException {
        // Reemplaza estos valores con los tuyos
        String bucketName = "hdfscomp";
        String namespace = "axjdbahuj08e";
        String ociUri = "oci://" + bucketName + "@" + namespace + "/";
        String destFile = ociUri + "ejemplo-oci.txt";
        String mensaje = "Este es un ejemplo de subida a Oracle Object Storage via HDFS connector.\n";

        // La configuración debería cargar core-site.xml (con fs.oci.*) desde el CLASSPATH o ruta por defecto
        Configuration conf = new Configuration();

        // DEBUG: Mostrar información de diagnóstico sobre core-site.xml buscado
        String coreSiteLocations =
                "Busca core-site.xml en, por orden:\n" +
                "  1. Ruta absoluta que añadas vía conf.addResource(new Path(\"/ruta/absoluta/al/core-site.xml\"))\n" +
                "  2. CLASSPATH (src/main/resources o target/classes en Maven)\n" +
                "  3. $HADOOP_CONF_DIR/core-site.xml\n" +
                "  4. $HADOOP_HOME/etc/hadoop/core-site.xml";
        System.out.println("=== DEBUG: UBICACIONES TÍPICAS DE core-site.xml EN HADOOP ===");
        System.out.println(coreSiteLocations);
        System.out.println("=== FIN ubicaciones ===");

        // IMPRIMIR SOLO CONFIGURACIÓN QUE SEA fs.oci.*
        System.out.println("=== DEBUG: CONFIGURACIÓN DE HADOOP fs.oci.* ===");
        for (java.util.Map.Entry<String, String> entry : conf) {
            if (entry.getKey().startsWith("fs.oci.")) {
                System.out.println(entry.getKey() + " = " + entry.getValue());
            }
        }
        System.out.println("=== FIN CONFIGURACIÓN fs.oci.* ===");

        // Si quieres especificar manualmente el core-site.xml:
        // conf.addResource(new Path("/ruta/absoluta/al/core-site.xml"));

        // Para logs de depuración en la consola (si usas slf4j-simple)
        System.setProperty("org.slf4j.simpleLogger.logFile", "System.out");
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "debug");

        FileSystem fs;
        try {
            fs = FileSystem.get(URI.create(ociUri), conf);
        } catch (org.apache.hadoop.fs.UnsupportedFileSystemException e) {
            System.err.println("ERROR: No se reconoce el scheme oci://. Asegúrate de que:");
            System.err.println("- El jar oci-hdfs-connector y todas sus dependencias están en el CLASSPATH.");
            System.err.println("- core-site.xml está en el CLASSPATH con las credenciales correctas.");
            System.err.println("- Has sustituido MyBucket y MyNamespace por los valores reales.");
            throw e;
        }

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
