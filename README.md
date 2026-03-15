# Hadoop + Spark + OCI Examples

Repositorio con ejemplos Java y benchmarks para comparar acceso a datos en:
- HDFS
- OCI Object Storage (vía `oci-hdfs-connector`)
- Spark SQL / YARN
- Iceberg y Parquet + MapReduce

## Requisitos

- `podman` y `podman-compose` (o `podman compose`)
- Java 11+
- Maven 3.8+
- Credenciales OCI válidas (tenancy/user/fingerprint/key/region)

## Configuración mínima

1. Crea/ajusta `src/main/resources/core-site.xml` con tu configuración OCI/HDFS.
2. Asegura que la ruta de clave privada usada por `Makefile` (`OCI_KEY`) exista.

Por defecto `Makefile` define:

```make
OCI_KEY := /ruta/a/tu/clave-oci.pem
```

Puedes editar esa línea o sobreescribirla al ejecutar:

```bash
make ex-hive-style-yarn OCI_KEY=$HOME/.oci/tu-clave.pem
```

## Levantar entorno

```bash
make start
make ps
```

Comandos útiles:

```bash
make logs
make shell
make down
make reset
```

## Ejecutar ejemplos locales (dentro del contenedor)

Prepara clases y dependencias:

```bash
make examples-prepare
make examples-fix-classpath
```

Ejemplos disponibles:

```bash
make ex-hdfs-write
make ex-hdfs-list
make ex-hdfs-wordcount
make ex-oci-write
make ex-parquet-mr
make ex-iceberg-dual
make ex-iceberg-trino
make ex-spark-dual
make ex-hive-style
```

## Ejecutar en Spark sobre YARN

Benchmark Spark dual:

```bash
make ex-spark-dual-yarn
```

Benchmark Spark estilo Hive:

```bash
make ex-hive-style-yarn
```

Versión más estable (jar en HDFS):

```bash
make ex-hive-style-yarn-stable
```

Estado YARN:

```bash
make yarn-nodes
make yarn-apps
```

## Notas de operación

- Mantén espacio libre suficiente en `host-data/hadoop` para evitar nodos YARN `UNHEALTHY`.
- Si hay conflictos de classpath (Jersey/JAX-RS/Guava), usa los targets ya incluidos:
  - `yarn-fix-oci-classpath`
  - `examples-fix-classpath`
- El repositorio incluye `src/main/resources/spark-log4j2.properties` para reducir ruido en logs de Spark.

## Estructura principal

- `src/main/java/`: ejemplos y benchmarks.
- `src/main/resources/core-site.xml`: configuración HDFS/OCI.
- `Dockerfile` y `compose.yml`: entorno contenedorizado.
- `Makefile`: flujo principal de build, preparación y ejecución.
