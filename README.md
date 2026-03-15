# Ejecucion de ejemplos (v2 validada)

Esta guia usa comandos **probados** en tu entorno actual.

## 0) Levantar entorno

```bash
cd /Users/JMUGUETA/hadoop
make start
make ps
```

Nota: el RPC de HDFS hacia host esta mapeado como `29000:9000`.
Nota: para YARN/Spark deja al menos ~10 GB libres en `./host-data/hadoop` (montado como `/data` en el contenedor). Si `/data` esta al 100%, las apps suelen quedarse en `ACCEPTED`.

## 1) Preparar runtime dentro del contenedor

Compila y copia clases/dependencias:

```bash
mvn -q -DskipTests compile dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/dependency
podman exec hadoop sh -lc 'mkdir -p /tmp/lib /tmp/java-src /tmp/java-classes /tmp/parquet-classes /tmp/iceberg-classes /tmp/spark-classes'
podman cp target/dependency/. hadoop:/tmp/lib/
podman cp src/main/java/. hadoop:/tmp/java-src/
podman cp src/main/resources/core-site.xml hadoop:/tmp/core-site.xml
podman cp ~/.oci/exolum.key.pem hadoop:/tmp/exolum.key.pem
podman exec hadoop sh -lc 'chmod 600 /tmp/exolum.key.pem && sed -i "s|<value>/Users/JMUGUETA/.oci/exolum.key.pem</value>|<value>/tmp/exolum.key.pem</value>|" /tmp/core-site.xml'
```

## 2) Limpiar classpath para OCI/Spark (importante)

Evita conflictos Jersey 1.x / JAX-RS y SLF4J:

```bash
podman exec hadoop sh -lc 'rm -f /tmp/lib/jersey-core-1.19.4.jar /tmp/lib/jersey-client-1.19.4.jar /tmp/lib/jersey-server-1.19.4.jar /tmp/lib/jersey-servlet-1.19.4.jar /tmp/lib/jersey-guice-1.19.4.jar /tmp/lib/jersey-json-1.20.jar /tmp/lib/jsr311-api-1.1.1.jar /tmp/lib/avro-1.7.7.jar /tmp/lib/slf4j-log4j12-1.7.25.jar'
```

## 3) Ejemplos Java basicos

### HDFSWriteExample
```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWriteExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWriteExample'
```

### HDFSListFilesExample
```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSListFilesExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSListFilesExample'
```

### HDFSWordCountExample
```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWordCountExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWordCountExample'
```

### HDFSWriteOCIExample
```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWriteOCIExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWriteOCIExample'
```

## 4) Benchmark Parquet + MapReduce (HDFS + OCI)

```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/parquet-classes /tmp/java-src/ParquetMapReduceBenchmark.java && java -cp "/tmp/parquet-classes:/tmp/lib/*:/tmp" ParquetMapReduceBenchmark --rows=10000 --core-site=/tmp/core-site.xml --framework=local --run-hdfs=true --run-oci=true --hdfs-input=/hdfscomp/parquet-benchmark/input/events.parquet --hdfs-output=/hdfscomp/parquet-benchmark/output-hdfs --oci-input=oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/input/events.parquet --oci-output=oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/output-oci'
```

## 5) Benchmark Iceberg (HDFS + OCI)

```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/iceberg-classes /tmp/java-src/IcebergBenchmark.java && java -cp "/tmp/iceberg-classes:/tmp/lib/*:/tmp" IcebergBenchmark --rows=1000000 --core-site=/tmp/core-site.xml --run-hdfs=true --run-oci=true --run-trino=false --hdfs-table=hdfs://localhost:9000/hdfscomp/iceberg-benchmark/hdfs_table --oci-table=oci://hdfscomp@axjdbahuj08e/hdfscomp/iceberg-benchmark/oci_table'
```

## 6) Benchmark Iceberg (solo Trino)

```bash
mvn -q -DskipTests compile exec:java \
  -Dexec.mainClass=IcebergBenchmark \
  -Dexec.args="--rows=1000000 --run-hdfs=false --run-oci=false --run-trino=true --trino-url=jdbc:trino://localhost:8080/iceberg/db --trino-table=iceberg_benchmark_trino_1m --trino-user=benchmark"
```

## 7) Ejemplo Spark dual (HDFS + OCI)

```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/spark-classes /tmp/java-src/SparkDualWordCountExample.java && java --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp "/tmp/spark-classes:/tmp/lib/*:/tmp" SparkDualWordCountExample --rows=10000 --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/spark-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/spark-benchmark'
```

Version YARN (aparece en ResourceManager `http://localhost:8088`):

```bash
make ex-spark-dual-yarn
make yarn-nodes
make yarn-apps
```

## 8) Benchmark tipo Hive (Spark SQL sobre tabla externa CSV, 1M filas, HDFS + OCI)

Clase: `SparkHiveStyleBenchmark`

```bash
podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/spark-classes /tmp/java-src/SparkHiveStyleBenchmark.java && java --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp "/tmp/spark-classes:/tmp/lib/*:/tmp" SparkHiveStyleBenchmark --rows=1000000 --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/hive-style-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/hive-style-benchmark'
```

Version YARN:

```bash
make ex-hive-style-yarn
make yarn-nodes
make yarn-apps
```

Si `make yarn-nodes` muestra `Total Nodes:0` o nodo `UNHEALTHY`, reconstruye la imagen para aplicar la config de YARN:

```bash
make down
make up
```

## 9) Operacion rapida

```bash
make logs
make shell
make down
make reset
```
