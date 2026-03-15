SHELL := /bin/sh
COMPOSE := $(shell if command -v podman-compose >/dev/null 2>&1; then echo "podman-compose"; else echo "podman compose"; fi)
DOCKER_CONFIG_LOCAL := $(CURDIR)/.docker-no-creds
OCI_KEY := /Users/JMUGUETA/.oci/exolum.key.pem

.PHONY: up start down logs ps shell rebuild status clean-data reset restart ensure-clean-name
.PHONY: examples examples-prepare examples-fix-classpath
.PHONY: ex-hdfs-write ex-hdfs-list ex-hdfs-wordcount ex-oci-write
.PHONY: ex-parquet-mr ex-iceberg-dual ex-iceberg-trino ex-spark-dual ex-hive-style
.PHONY: examples-package examples-package-fat yarn-prepare yarn-upload-app yarn-fix-oci-classpath ex-spark-dual-yarn ex-hive-style-yarn ex-hive-style-yarn-stable yarn-apps yarn-nodes

ensure-clean-name:
	-podman rm -f hadoop >/dev/null 2>&1 || true

up: ensure-clean-name
	mkdir -p ./host-data/hadoop ./host-data/shared
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) up -d --build

start: ensure-clean-name
	mkdir -p ./host-data/hadoop ./host-data/shared
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) up -d

down:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) down

rebuild:
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) build --no-cache

logs:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) logs -f hadoop

ps:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) ps

status: ps

shell:
	podman exec -it hadoop /bin/sh

clean-data:
	rm -rf ./host-data/hadoop
	mkdir -p ./host-data/hadoop

reset: down clean-data up

restart: down start

examples-prepare:
	mvn -q -DskipTests compile dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/dependency
	podman exec hadoop sh -lc 'mkdir -p /tmp/lib /tmp/java-src /tmp/java-classes /tmp/parquet-classes /tmp/iceberg-classes /tmp/spark-classes'
	podman cp target/dependency/. hadoop:/tmp/lib/
	podman cp src/main/java/. hadoop:/tmp/java-src/
	podman cp src/main/resources/core-site.xml hadoop:/tmp/core-site.xml
	podman cp $(OCI_KEY) hadoop:/tmp/exolum.key.pem
	podman exec hadoop sh -lc 'chmod 600 /tmp/exolum.key.pem && sed -i "s|<value>/Users/JMUGUETA/.oci/exolum.key.pem</value>|<value>/tmp/exolum.key.pem</value>|" /tmp/core-site.xml'

examples-fix-classpath:
	podman exec hadoop sh -lc 'rm -f /tmp/lib/jersey-core-1.19.4.jar /tmp/lib/jersey-client-1.19.4.jar /tmp/lib/jersey-server-1.19.4.jar /tmp/lib/jersey-servlet-1.19.4.jar /tmp/lib/jersey-guice-1.19.4.jar /tmp/lib/jersey-json-1.20.jar /tmp/lib/jsr311-api-1.1.1.jar /tmp/lib/avro-1.7.7.jar /tmp/lib/slf4j-log4j12-1.7.25.jar'

examples-package:
	mvn -q -DskipTests package
	podman cp target/hadoop-oci-examples-1.0.0.jar hadoop:/tmp/app.jar

examples-package-fat:
	mvn -q -DskipTests package
	podman cp target/hadoop-oci-examples-1.0.0-all.jar hadoop:/tmp/app-all.jar

yarn-prepare:
	podman cp src/main/resources/core-site.xml hadoop:/tmp/core-site.xml
	podman cp src/main/resources/spark-log4j2.properties hadoop:/tmp/spark-log4j2.properties
	podman cp $(OCI_KEY) hadoop:/tmp/exolum.key.pem
	podman exec hadoop sh -lc 'chmod 600 /tmp/exolum.key.pem && sed -i "s|<value>/Users/JMUGUETA/.oci/exolum.key.pem</value>|<value>/tmp/exolum.key.pem</value>|" /tmp/core-site.xml'

yarn-upload-app: examples-package-fat
	podman exec hadoop sh -lc 'hdfs dfs -mkdir -p /user/root/apps && hdfs dfs -put -f /tmp/app-all.jar /user/root/apps/hadoop-oci-examples-1.0.0-all.jar'

yarn-fix-oci-classpath:
	podman exec hadoop sh -lc 'mkdir -p /opt/hadoop/lib-conflict && for d in /opt/hadoop/share/hadoop/common/lib /opt/hadoop/share/hadoop/hdfs/lib; do for f in jsr311-api-1.1.1.jar jersey-core-1.19.4.jar jersey-server-1.19.4.jar jersey-servlet-1.19.4.jar jersey-json-1.20.jar; do if [ -f $$d/$$f ]; then mv $$d/$$f /opt/hadoop/lib-conflict/; fi; done; done'

ex-hdfs-write:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWriteExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWriteExample'

ex-hdfs-list:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSListFilesExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSListFilesExample'

ex-hdfs-wordcount:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWordCountExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWordCountExample'

ex-oci-write:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/java-classes /tmp/java-src/HDFSWriteOCIExample.java && java -cp "/tmp/java-classes:/tmp/lib/*:/tmp" HDFSWriteOCIExample'

ex-parquet-mr:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/parquet-classes /tmp/java-src/ParquetMapReduceBenchmark.java && java -cp "/tmp/parquet-classes:/tmp/lib/*:/tmp" ParquetMapReduceBenchmark --rows=10000 --core-site=/tmp/core-site.xml --framework=local --run-hdfs=true --run-oci=true --hdfs-input=/hdfscomp/parquet-benchmark/input/events.parquet --hdfs-output=/hdfscomp/parquet-benchmark/output-hdfs --oci-input=oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/input/events.parquet --oci-output=oci://hdfscomp@axjdbahuj08e/hdfscomp/parquet-benchmark/output-oci'

ex-iceberg-dual:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/iceberg-classes /tmp/java-src/IcebergBenchmark.java && java -cp "/tmp/iceberg-classes:/tmp/lib/*:/tmp" IcebergBenchmark --rows=1000000 --core-site=/tmp/core-site.xml --run-hdfs=true --run-oci=true --run-trino=false --hdfs-table=hdfs://localhost:9000/hdfscomp/iceberg-benchmark/hdfs_table --oci-table=oci://hdfscomp@axjdbahuj08e/hdfscomp/iceberg-benchmark/oci_table'

ex-iceberg-trino:
	mvn -q -DskipTests compile exec:java -Dexec.mainClass=IcebergBenchmark -Dexec.args="--rows=1000000 --run-hdfs=false --run-oci=false --run-trino=true --trino-url=jdbc:trino://localhost:8080/iceberg/db --trino-table=iceberg_benchmark_trino_1m --trino-user=benchmark"

ex-spark-dual:
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/spark-classes /tmp/java-src/SparkDualWordCountExample.java && java --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp "/tmp/spark-classes:/tmp/lib/*:/tmp" SparkDualWordCountExample --rows=10000000 --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/spark-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/spark-benchmark'

ex-spark-dual-yarn: yarn-prepare yarn-fix-oci-classpath examples-package-fat
	podman exec hadoop sh -lc 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop; export HADOOP_ROOT_LOGGER=ERROR,console; spark-submit --master yarn --deploy-mode client --class SparkDualWordCountExample --conf spark.driver.userClassPathFirst=true --conf spark.executor.userClassPathFirst=true --conf spark.ui.showConsoleProgress=false --conf spark.yarn.stagingDir=hdfs://localhost:9000/user --conf spark.driver.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.executor.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.driver.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" --conf spark.executor.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" /tmp/app-all.jar --rows=10000000 --spark-master=yarn --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/spark-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/spark-benchmark'

ex-hive-style: examples-prepare examples-fix-classpath
	podman exec hadoop sh -lc 'javac -cp "/tmp/lib/*" -d /tmp/spark-classes /tmp/java-src/SparkHiveStyleBenchmark.java && java --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp "/tmp/spark-classes:/tmp/lib/*:/tmp" SparkHiveStyleBenchmark --rows=1000000 --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/hive-style-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/hive-style-benchmark'

ex-hive-style-yarn: yarn-prepare yarn-fix-oci-classpath examples-package-fat
	podman exec hadoop sh -lc 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop; export HADOOP_ROOT_LOGGER=ERROR,console; spark-submit --master yarn --deploy-mode client --class SparkHiveStyleBenchmark --conf spark.driver.userClassPathFirst=true --conf spark.executor.userClassPathFirst=true --conf spark.ui.showConsoleProgress=false --conf spark.yarn.stagingDir=hdfs://localhost:9000/user --conf spark.driver.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.executor.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.driver.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" --conf spark.executor.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" /tmp/app-all.jar --rows=1000000 --spark-master=yarn --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/hive-style-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/hive-style-benchmark'

ex-hive-style-yarn-stable: yarn-prepare yarn-fix-oci-classpath yarn-upload-app
	podman exec hadoop sh -lc 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop; export HADOOP_ROOT_LOGGER=ERROR,console; spark-submit --master yarn --deploy-mode client --class SparkHiveStyleBenchmark --conf spark.ui.showConsoleProgress=false --conf spark.dynamicAllocation.enabled=false --conf spark.executor.instances=1 --conf spark.yarn.jars=local:/opt/spark/jars/* --conf spark.yarn.stagingDir=hdfs://localhost:9000/user --conf spark.driver.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.executor.extraClassPath=/opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar:/opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar:/opt/hadoop/share/hadoop/common/lib/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar --conf spark.driver.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" --conf spark.executor.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dlog4j2.configurationFile=file:/tmp/spark-log4j2.properties" hdfs://localhost:9000/user/root/apps/hadoop-oci-examples-1.0.0-all.jar --rows=1000000 --spark-master=yarn --run-hdfs=true --run-oci=true --core-site=/tmp/core-site.xml --hdfs-base=hdfs://localhost:9000/hdfscomp/hive-style-benchmark --oci-base=oci://hdfscomp@axjdbahuj08e/hdfscomp/hive-style-benchmark'

yarn-apps:
	podman exec hadoop sh -lc 'yarn application -list'

yarn-nodes:
	podman exec hadoop sh -lc 'yarn node -list'

examples: examples-prepare examples-fix-classpath ex-hdfs-write ex-hdfs-list ex-hdfs-wordcount ex-oci-write ex-parquet-mr ex-iceberg-dual ex-iceberg-trino ex-spark-dual ex-hive-style
