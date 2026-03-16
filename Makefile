SHELL := /bin/sh
COMPOSE := $(shell if command -v podman-compose >/dev/null 2>&1; then echo "podman-compose"; else echo "podman compose"; fi)
COMPOSE_OCI_YARN := -f compose.yml -f compose.oci-yarn.yml
DOCKER_CONFIG_LOCAL := $(CURDIR)/.docker-no-creds
OCI_KEY := /path/to/your/oci-key.pem
OCI_KEY_TMP := /tmp/oci-api-key.pem
CORE_SITE_FILE := $(shell if [ -f src/main/resources/core-site.xml ]; then echo src/main/resources/core-site.xml; else echo core-site.xml.example; fi)
RUN_DATE := 2026-03-15
OCI_NAMESPACE := your-namespace
OCI_BUCKET := your-bucket
OCI_RISK_PREFIX := banking/risk
OCI_HIVE_PREFIX := banking/hive
OCI_HIVE_PARTITIONED_PREFIX := banking/hive-partitioned
SPARK_K8S_IMAGE := localhost/ocihdfsconnlab-spark:3.5.1
KIND_CLUSTER_NAME := kind
BASELINE_OUTPUT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_RISK_PREFIX)/output/account_daily/dt=$(RUN_DATE)
PARITY_LEFT_PATH := $(BASELINE_OUTPUT_PATH)
PARITY_RIGHT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_RISK_PREFIX)/output_spark/account_daily/dt=$(RUN_DATE)
HIVE_BASELINE_OUTPUT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PREFIX)/output/customer_daily_features/dt=$(RUN_DATE)
HIVE_PARITY_LEFT_PATH := $(HIVE_BASELINE_OUTPUT_PATH)
HIVE_PARITY_RIGHT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PREFIX)/output_spark/customer_daily_features/dt=$(RUN_DATE)
HIVE_PARTITIONED_BASELINE_OUTPUT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PARTITIONED_PREFIX)/partitioned_output/customer_country_daily_features
HIVE_PARTITIONED_MIGRATED_OUTPUT_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PARTITIONED_PREFIX)/partitioned_output_spark/customer_country_daily_features
HIVE_PARTITIONED_BASELINE_PARITY_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PARTITIONED_PREFIX)/partitioned_output_parity_flat/customer_country_daily_features
HIVE_PARTITIONED_MIGRATED_PARITY_PATH := oci://$(OCI_BUCKET)@$(OCI_NAMESPACE)/$(OCI_HIVE_PARTITIONED_PREFIX)/partitioned_output_spark_parity_flat/customer_country_daily_features
HIVE_PARTITIONED_PARITY_LEFT_PATH := $(HIVE_PARTITIONED_BASELINE_PARITY_PATH)
HIVE_PARTITIONED_PARITY_RIGHT_PATH := $(HIVE_PARTITIONED_MIGRATED_PARITY_PATH)
PARITY_SAMPLE_SIZE := 25
PARITY_FAIL_ON_DIFF := true

.PHONY: up start down logs ps shell rebuild status clean-data reset restart ensure-clean-name
.PHONY: up-oci-yarn start-oci-yarn down-oci-yarn logs-oci-yarn ps-oci-yarn rebuild-oci-yarn restart-oci-yarn status-oci-yarn
.PHONY: examples examples-prepare yarn-prepare yarn-fix-oci-classpath restore-hadoop-lib-conflict lib-fix-oci-classpath yarn-apps yarn-nodes
.PHONY: ex-banking-risk-hdfs ex-banking-risk-legacy ex-banking-risk-oci ex-banking-risk-oci-generate ex-banking-risk-oci-yarn
.PHONY: spark-package spark-k8s-image kind-load-spark-image
.PHONY: k8s-spark-namespace k8s-spark-rbac k8s-spark-submit k8s-spark-delete k8s-spark-status
.PHONY: k8s-spark-operator-install k8s-spark-bootstrap
.PHONY: k8s-spark-parity-submit k8s-spark-parity-delete
.PHONY: k8s-spark-baseline-submit k8s-spark-baseline-delete
.PHONY: k8s-spark-parity-submit-vars k8s-spark-baseline-submit-vars
.PHONY: k8s-spark-hive-generate-submit k8s-spark-hive-generate-delete
.PHONY: k8s-spark-hive-submit k8s-spark-hive-delete
.PHONY: k8s-spark-hive-baseline-submit k8s-spark-hive-baseline-delete
.PHONY: k8s-spark-hive-parity-submit k8s-spark-hive-parity-delete
.PHONY: k8s-spark-hive-baseline-submit-vars k8s-spark-hive-parity-submit-vars
.PHONY: k8s-spark-hive-partitioned-generate-submit k8s-spark-hive-partitioned-generate-delete
.PHONY: k8s-spark-hive-partitioned-submit k8s-spark-hive-partitioned-delete
.PHONY: k8s-spark-hive-partitioned-baseline-submit k8s-spark-hive-partitioned-baseline-delete
.PHONY: k8s-spark-hive-partitioned-parity-submit k8s-spark-hive-partitioned-parity-delete
.PHONY: k8s-spark-hive-partitioned-baseline-submit-vars k8s-spark-hive-partitioned-submit-vars k8s-spark-hive-partitioned-parity-submit-vars
.PHONY: observability-status observability-grafana-forward observability-kiali-forward observability-prometheus-forward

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

up-oci-yarn: ensure-clean-name
	mkdir -p ./host-data-oci-yarn/hadoop ./host-data-oci-yarn/shared
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) up -d --build

start-oci-yarn: ensure-clean-name
	mkdir -p ./host-data-oci-yarn/hadoop ./host-data-oci-yarn/shared
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) up -d

down-oci-yarn:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) down

rebuild-oci-yarn:
	mkdir -p $(DOCKER_CONFIG_LOCAL)
	printf '{ "auths": {} }\n' > $(DOCKER_CONFIG_LOCAL)/config.json
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) build --no-cache

logs-oci-yarn:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) logs -f hadoop

ps-oci-yarn:
	DOCKER_CONFIG=$(DOCKER_CONFIG_LOCAL) $(COMPOSE) $(COMPOSE_OCI_YARN) ps

status-oci-yarn: ps-oci-yarn

restart-oci-yarn: down-oci-yarn start-oci-yarn

examples-prepare:
	mvn -q -DskipTests compile dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/dependency
	podman exec hadoop sh -lc 'mkdir -p /tmp/lib /tmp/java-src /tmp/banking-classes'
	podman cp target/dependency/. hadoop:/tmp/lib/
	podman cp src/main/java/. hadoop:/tmp/java-src/
	podman cp $(CORE_SITE_FILE) hadoop:/tmp/core-site.xml
	@if [ -f "$(OCI_KEY)" ]; then \
		podman cp $(OCI_KEY) hadoop:$(OCI_KEY_TMP); \
		podman exec hadoop sh -lc 'chmod 600 $(OCI_KEY_TMP) && sed -i -E "s|<value>[^<]*\\.pem</value>|<value>$(OCI_KEY_TMP)</value>|" /tmp/core-site.xml'; \
	else \
		echo "Skipping OCI key copy in examples-prepare (OCI_KEY not found): $(OCI_KEY)"; \
	fi

yarn-prepare:
	podman cp $(CORE_SITE_FILE) hadoop:/tmp/core-site.xml
	@if [ -f "$(OCI_KEY)" ]; then \
		podman cp $(OCI_KEY) hadoop:$(OCI_KEY_TMP); \
		podman exec hadoop sh -lc 'chmod 600 $(OCI_KEY_TMP) && sed -i -E "s|<value>[^<]*\\.pem</value>|<value>$(OCI_KEY_TMP)</value>|" /tmp/core-site.xml'; \
	else \
		echo "Skipping OCI key copy in yarn-prepare (OCI_KEY not found): $(OCI_KEY)"; \
	fi

yarn-fix-oci-classpath:
	podman exec hadoop sh -lc 'mkdir -p /opt/hadoop/lib-conflict && for d in /opt/hadoop/share/hadoop/common/lib /opt/hadoop/share/hadoop/hdfs/lib /opt/hadoop/share/hadoop/yarn/lib; do for f in jsr311-api-1.1.1.jar; do if [ -f $$d/$$f ]; then mv $$d/$$f /opt/hadoop/lib-conflict/; fi; done; done'

restore-hadoop-lib-conflict:
	podman exec hadoop sh -lc 'if [ -d /opt/hadoop/lib-conflict ]; then for d in /opt/hadoop/share/hadoop/common/lib /opt/hadoop/share/hadoop/hdfs/lib /opt/hadoop/share/hadoop/yarn/lib; do for f in jsr311-api-1.1.1.jar jersey-core-1.19.4.jar jersey-server-1.19.4.jar jersey-servlet-1.19.4.jar jersey-json-1.20.jar jersey-client-1.19.4.jar jersey-guice-1.19.4.jar; do if [ -f /opt/hadoop/lib-conflict/$$f ] && [ ! -f $$d/$$f ]; then cp /opt/hadoop/lib-conflict/$$f $$d/$$f; fi; done; done; fi'

lib-fix-oci-classpath:
	podman exec hadoop sh -lc 'rm -f /tmp/lib/hadoop-*.jar /tmp/lib/spark-*.jar /tmp/lib/scala-*.jar /tmp/lib/iceberg-*.jar /tmp/lib/parquet-*.jar /tmp/lib/trino-*.jar /tmp/lib/hive-storage-api-*.jar /tmp/lib/jsr311-api-1.1.1.jar /tmp/lib/jersey-core-1.19.4.jar /tmp/lib/jersey-server-1.19.4.jar /tmp/lib/jersey-servlet-1.19.4.jar /tmp/lib/jersey-json-1.20.jar /tmp/lib/jersey-client-1.19.4.jar /tmp/lib/jersey-guice-1.19.4.jar'

ex-banking-risk-hdfs: examples-prepare
	podman exec hadoop sh -lc 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop; HADOOP_RUNTIME_CP="/opt/hadoop/etc/hadoop:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/hdfs/lib/*:/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/yarn/*:/opt/hadoop/share/hadoop/yarn/lib/*"; javac -cp "$$HADOOP_RUNTIME_CP:/tmp/lib/*" -d /tmp/banking-classes /tmp/java-src/BankingRiskAggregationMapReduceHDFS.java && jar -cf /tmp/banking-hdfs-job.jar -C /tmp/banking-classes . && hadoop jar /tmp/banking-hdfs-job.jar BankingRiskAggregationMapReduceHDFS --profile=legacy --rows=500000 --framework=yarn --queue=default --input=hdfs://localhost:9000/data/landing/banking/transactions/dt=$(RUN_DATE)/transactions.csv --output=hdfs://localhost:9000/data/warehouse/risk/account_daily/dt=$(RUN_DATE) --generate=true'

ex-banking-risk-legacy: ex-banking-risk-hdfs

ex-banking-risk-oci-generate: examples-prepare lib-fix-oci-classpath
	podman exec hadoop sh -lc 'HADOOP_RUNTIME_CP="/opt/hadoop/etc/hadoop:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/hadoop-annotations-3.4.1.jar:/opt/hadoop/share/hadoop/common/lib/hadoop-shaded-guava-1.3.0.jar:/opt/hadoop/share/hadoop/common/lib/hadoop-shaded-protobuf_3_25-1.3.0.jar:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/yarn/*:/opt/hadoop/share/hadoop/yarn/lib/*"; javac -cp "$$HADOOP_RUNTIME_CP:/tmp/lib/*" -d /tmp/banking-classes /tmp/java-src/BankingRiskAggregationMapReduceHDFS.java /tmp/java-src/BankingRiskAggregationMapReduceOCI.java && java -Djavax.ws.rs.ext.RuntimeDelegate=org.glassfish.jersey.internal.RuntimeDelegateImpl -cp "$$HADOOP_RUNTIME_CP:/tmp/banking-classes:/tmp/lib/*:/tmp" BankingRiskAggregationMapReduceOCI --framework=local --rows=500000 --run-date=$(RUN_DATE) --core-site=/tmp/core-site.xml --oci-bucket=$(OCI_BUCKET) --oci-namespace=$(OCI_NAMESPACE) --oci-prefix=$(OCI_RISK_PREFIX) --generate=true --generate-only=true'

ex-banking-risk-oci-yarn: examples-prepare yarn-prepare restore-hadoop-lib-conflict yarn-fix-oci-classpath lib-fix-oci-classpath
	podman exec hadoop sh -lc 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop; HADOOP_RUNTIME_CP="/opt/hadoop/etc/hadoop:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/hadoop-annotations-3.4.1.jar:/opt/hadoop/share/hadoop/common/lib/hadoop-shaded-guava-1.3.0.jar:/opt/hadoop/share/hadoop/common/lib/hadoop-shaded-protobuf_3_25-1.3.0.jar:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/yarn/*:/opt/hadoop/share/hadoop/yarn/lib/*"; javac -cp "$$HADOOP_RUNTIME_CP:/tmp/lib/*" -d /tmp/banking-classes /tmp/java-src/BankingRiskAggregationMapReduceHDFS.java /tmp/java-src/BankingRiskAggregationMapReduceOCI.java && jar -cf /tmp/banking-oci-job.jar -C /tmp/banking-classes . && java -Djavax.ws.rs.ext.RuntimeDelegate=org.glassfish.jersey.internal.RuntimeDelegateImpl -cp "$$HADOOP_RUNTIME_CP:/tmp/banking-classes:/tmp/lib/*:/tmp" BankingRiskAggregationMapReduceOCI --framework=yarn --rows=500000 --queue=default --run-date=$(RUN_DATE) --core-site=/tmp/core-site.xml --oci-bucket=$(OCI_BUCKET) --oci-namespace=$(OCI_NAMESPACE) --oci-prefix=$(OCI_RISK_PREFIX) --job-jar=/tmp/banking-oci-job.jar --generate=false'

ex-banking-risk-oci: ex-banking-risk-oci-generate ex-banking-risk-oci-yarn

yarn-apps:
	podman exec hadoop sh -lc 'yarn application -list'

yarn-nodes:
	podman exec hadoop sh -lc 'yarn node -list'

examples: ex-banking-risk-hdfs ex-banking-risk-oci

spark-package:
	mvn -q -DskipTests package

spark-k8s-image: spark-package
	podman build -f Dockerfile.spark-k8s -t $(SPARK_K8S_IMAGE) .

kind-load-spark-image: spark-k8s-image
	podman save -o /tmp/ocihdfsconnlab-spark.tar $(SPARK_K8S_IMAGE)
	kind load image-archive /tmp/ocihdfsconnlab-spark.tar --name $(KIND_CLUSTER_NAME)

k8s-spark-operator-install:
	helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null 2>&1 || true
	helm repo update
	helm upgrade --install spark-operator spark-operator/spark-operator \
		--namespace spark-operator --create-namespace \
		--set 'spark.jobNamespaces[0]=spark-jobs' \
		--set webhook.enable=false \
		--set 'controller.annotations.prometheus\.io/scrape=true' \
		--set 'controller.annotations.prometheus\.io/port=8080' \
		--set 'controller.annotations.prometheus\.io/path=/metrics'

k8s-spark-namespace:
	kubectl apply -f k8s/spark/namespace.yaml

k8s-spark-rbac:
	kubectl apply -f k8s/spark/rbac.yaml

k8s-spark-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-risk-oci.yaml

k8s-spark-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-risk-oci.yaml --ignore-not-found=true

k8s-spark-parity-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-risk-parity.yaml

k8s-spark-parity-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-risk-parity.yaml
	kubectl patch sparkapplication banking-risk-parity -n spark-jobs --type merge -p '{"spec":{"arguments":["--left=$(PARITY_LEFT_PATH)","--right=$(PARITY_RIGHT_PATH)","--sample-size=$(PARITY_SAMPLE_SIZE)","--fail-on-diff=$(PARITY_FAIL_ON_DIFF)"]}}'

k8s-spark-parity-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-risk-parity.yaml --ignore-not-found=true

k8s-spark-baseline-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-risk-baseline.yaml

k8s-spark-baseline-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-risk-baseline.yaml
	kubectl patch sparkapplication banking-risk-baseline -n spark-jobs --type merge -p '{"spec":{"arguments":["--profile=oci","--run-date=$(RUN_DATE)","--rows=500000","--generate=false","--oci-bucket=$(OCI_BUCKET)","--oci-namespace=$(OCI_NAMESPACE)","--oci-prefix=$(OCI_RISK_PREFIX)","--core-site=/opt/spark/conf/core-site.xml","--output=$(BASELINE_OUTPUT_PATH)","--output-partitions=8"]}}'

k8s-spark-baseline-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-risk-baseline.yaml --ignore-not-found=true

k8s-spark-hive-generate-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-generate.yaml

k8s-spark-hive-generate-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-generate.yaml --ignore-not-found=true

k8s-spark-hive-baseline-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-baseline.yaml

k8s-spark-hive-baseline-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-baseline.yaml
	kubectl patch sparkapplication banking-hive-baseline -n spark-jobs --type merge -p '{"spec":{"arguments":["--profile=oci","--run-date=$(RUN_DATE)","--rows=300000","--generate=false","--oci-bucket=$(OCI_BUCKET)","--oci-namespace=$(OCI_NAMESPACE)","--oci-prefix=$(OCI_HIVE_PREFIX)","--core-site=/opt/spark/conf/core-site.xml","--output=$(HIVE_BASELINE_OUTPUT_PATH)","--output-partitions=8"]}}'

k8s-spark-hive-baseline-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-baseline.yaml --ignore-not-found=true

k8s-spark-hive-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-oci.yaml

k8s-spark-hive-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-oci.yaml --ignore-not-found=true

k8s-spark-hive-parity-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-parity.yaml

k8s-spark-hive-parity-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-parity.yaml
	kubectl patch sparkapplication banking-hive-parity -n spark-jobs --type merge -p '{"spec":{"arguments":["--left=$(HIVE_PARITY_LEFT_PATH)","--right=$(HIVE_PARITY_RIGHT_PATH)","--sample-size=$(PARITY_SAMPLE_SIZE)","--fail-on-diff=$(PARITY_FAIL_ON_DIFF)"]}}'

k8s-spark-hive-parity-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-parity.yaml --ignore-not-found=true

k8s-spark-hive-partitioned-generate-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-generate.yaml

k8s-spark-hive-partitioned-generate-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-partitioned-generate.yaml --ignore-not-found=true

k8s-spark-hive-partitioned-baseline-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-baseline.yaml

k8s-spark-hive-partitioned-baseline-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-baseline.yaml
	kubectl patch sparkapplication banking-hive-partitioned-baseline -n spark-jobs --type merge -p '{"spec":{"arguments":["--profile=oci","--run-date=$(RUN_DATE)","--rows=250000","--generate=false","--oci-bucket=$(OCI_BUCKET)","--oci-namespace=$(OCI_NAMESPACE)","--oci-prefix=$(OCI_HIVE_PARTITIONED_PREFIX)","--core-site=/opt/spark/conf/core-site.xml","--output=$(HIVE_PARTITIONED_BASELINE_OUTPUT_PATH)","--parity-output=$(HIVE_PARTITIONED_BASELINE_PARITY_PATH)","--output-partitions=16"]}}'

k8s-spark-hive-partitioned-baseline-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-partitioned-baseline.yaml --ignore-not-found=true

k8s-spark-hive-partitioned-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-oci.yaml

k8s-spark-hive-partitioned-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-oci.yaml
	kubectl patch sparkapplication banking-hive-partitioned-oci -n spark-jobs --type merge -p '{"spec":{"arguments":["--profile=oci","--run-date=$(RUN_DATE)","--rows=250000","--generate=false","--oci-bucket=$(OCI_BUCKET)","--oci-namespace=$(OCI_NAMESPACE)","--oci-prefix=$(OCI_HIVE_PARTITIONED_PREFIX)","--core-site=/opt/spark/conf/core-site.xml","--output=$(HIVE_PARTITIONED_MIGRATED_OUTPUT_PATH)","--parity-output=$(HIVE_PARTITIONED_MIGRATED_PARITY_PATH)","--output-partitions=16"]}}'

k8s-spark-hive-partitioned-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-partitioned-oci.yaml --ignore-not-found=true

k8s-spark-hive-partitioned-parity-submit:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-parity.yaml

k8s-spark-hive-partitioned-parity-submit-vars:
	kubectl apply -f k8s/spark/sparkapplication-banking-hive-partitioned-parity.yaml
	kubectl patch sparkapplication banking-hive-partitioned-parity -n spark-jobs --type merge -p '{"spec":{"arguments":["--left=$(HIVE_PARTITIONED_PARITY_LEFT_PATH)","--right=$(HIVE_PARTITIONED_PARITY_RIGHT_PATH)","--sample-size=$(PARITY_SAMPLE_SIZE)","--fail-on-diff=$(PARITY_FAIL_ON_DIFF)"]}}'

k8s-spark-hive-partitioned-parity-delete:
	kubectl delete -f k8s/spark/sparkapplication-banking-hive-partitioned-parity.yaml --ignore-not-found=true

k8s-spark-status:
	kubectl get sparkapplications -n spark-jobs
	kubectl get pods -n spark-jobs -o wide

k8s-spark-bootstrap: k8s-spark-namespace k8s-spark-rbac

observability-status:
	kubectl get pods -n istio-system | rg 'grafana|kiali|prometheus|istiod|ingressgateway' || true
	kubectl get pods -n spark-operator
	kubectl get pods -n spark-jobs

observability-grafana-forward:
	kubectl port-forward -n istio-system svc/grafana 3000:3000

observability-kiali-forward:
	kubectl port-forward -n istio-system svc/kiali 20001:20001

observability-prometheus-forward:
	kubectl port-forward -n istio-system svc/prometheus 9090:9090
