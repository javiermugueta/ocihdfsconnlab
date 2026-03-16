# ocihdfsconnlab

A focused lab to migrate a representative legacy Hadoop banking pipeline from HDFS to OCI Object Storage using `oci-hdfs-connector`.

## What is included

- Legacy simulation app: `BankingRiskAggregationMapReduceHDFS`
- Migrated app: `BankingRiskAggregationMapReduceOCI`
- Production-scale migration app: `BankingRiskAggregationSparkOCI` (Spark on Kubernetes)
- Hive-style SQL migration app: `BankingCustomerDailyFeaturesHiveSql` (legacy profile + OCI profile on Spark)
- Podman-based container runtime (`podman` / `podman compose`)

Both apps implement the same business logic (daily per-account risk aggregation), so results can be compared across storage backends.

## Requirements

- `podman` and `podman-compose` (or `podman compose`)
- Java 11+
- Maven 3.8+
- Valid OCI credentials (tenancy/user/fingerprint/key/region)

## Minimal setup

1. Create or adjust `src/main/resources/core-site.xml` with your HDFS/OCI settings.
2. Ensure `OCI_KEY` points to your OCI private key when running OCI targets.

Default `Makefile` variables:

```make
OCI_KEY := /path/to/your/oci-key.pem
OCI_BUCKET := your-bucket
OCI_NAMESPACE := your-namespace
RUN_DATE := 2026-03-15
```

Example override:

```bash
make ex-banking-risk-oci \
  OCI_KEY=$HOME/.oci/your-key.pem \
  OCI_BUCKET=<bucket> \
  OCI_NAMESPACE=<namespace>
```

## Start environment

```bash
make start
make ps
```

Useful commands:

```bash
make logs
make shell
make down
make reset
```

Dedicated OCI/YARN runtime profile (separate Dockerfile):

```bash
make start-oci-yarn
make ps-oci-yarn
make restart-oci-yarn
make down-oci-yarn
```

## Run the legacy and migrated apps

Legacy Cloudera-like simulation (MapReduce on YARN + HDFS paths):

```bash
make ex-banking-risk-hdfs
# alias:
make ex-banking-risk-legacy
```

Migrated version (MapReduce on YARN + OCI Object Storage paths):

```bash
make ex-banking-risk-oci \
  OCI_KEY=$HOME/.oci/your-key.pem \
  OCI_BUCKET=<bucket> \
  OCI_NAMESPACE=<namespace>
```

`ex-banking-risk-oci` runs in two phases:
1. Generate input data in OCI using local framework.
2. Execute the MapReduce job on YARN with `generate=false`.

Batch run for both:

```bash
make examples
```

YARN status:

```bash
make yarn-nodes
make yarn-apps
```

## Main structure

- `src/main/java/BankingRiskAggregationMapReduceHDFS.java`: legacy pipeline on HDFS.
- `src/main/java/BankingRiskAggregationMapReduceOCI.java`: migrated pipeline on OCI.
- `src/main/resources/core-site.xml`: HDFS/OCI connector configuration.
- `Makefile`: Podman build/run workflows.
- `Dockerfile` and `compose.yml`: containerized Hadoop/YARN runtime.

## Migration documentation

- `docs/migration-strategy.md`: HDFS -> OCI migration techniques.
- `docs/reference-architectures.md`: OCI runtime options for Cloudera-like workloads.
- `docs/scenario-backlog.md`: prioritized backlog for future realistic migration scenarios.
- `docs/spark-k8s-kind-runbook.md`: Spark-on-Kubernetes execution path using a local `kind` cluster.
- `docs/hive-migration-example.md`: end-to-end Hive table migration example (HDFS-style to OCI on Spark/Kubernetes).
- `docs/migration-playbook-template.md`: reusable application/program migration playbook with checklists, waves, and acceptance gates.

## Spark on Kubernetes (kind) quick start

```bash
make spark-k8s-image
make kind-load-spark-image
make k8s-spark-operator-install
make k8s-spark-bootstrap
kubectl apply -f k8s/spark/core-site.configmap.example.yaml
kubectl apply -f k8s/spark/oci-api-key.secret.example.yaml
make k8s-spark-submit
make k8s-spark-status
```

Parity validation (legacy output vs migrated output):

```bash
make k8s-spark-parity-submit
kubectl get sparkapplication banking-risk-parity -n spark-jobs -w
```

Parameterized baseline/parity (no YAML edits):

```bash
make k8s-spark-baseline-submit-vars RUN_DATE=2026-03-15
make k8s-spark-parity-submit-vars \
  RUN_DATE=2026-03-15 \
  PARITY_LEFT_PATH=oci://your-bucket@your-namespace/banking/risk/output/account_daily/dt=2026-03-15 \
  PARITY_RIGHT_PATH=oci://your-bucket@your-namespace/banking/risk/output_spark/account_daily/dt=2026-03-15
```

Monitoring baseline:

```bash
make observability-status
make observability-grafana-forward
make observability-kiali-forward
make observability-prometheus-forward
```

## Hive-style migration example (Spark on Kubernetes)

The example simulates a legacy Hive external-table batch (`banking_txn_raw_ext`) and migrates
storage from HDFS-style paths to OCI Object Storage while keeping SQL logic stable.

Run sequence:

```bash
# 1) Generate input data in OCI for the run date
make k8s-spark-hive-generate-submit

# 2) Write baseline output path
make k8s-spark-hive-baseline-submit-vars RUN_DATE=2026-03-15

# 3) Run migrated output path
make k8s-spark-hive-submit

# 4) Validate parity baseline vs migrated
make k8s-spark-hive-parity-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-parity -n spark-jobs -w
```

## Hive partitioned-table migration example (`dt`, `country`)

This scenario simulates a common Hive partitioned warehouse migration:

- baseline output: `.../partitioned_output/customer_country_daily_features`
- migrated output: `.../partitioned_output_spark/customer_country_daily_features`

Run sequence:

```bash
make k8s-spark-hive-partitioned-generate-delete
make k8s-spark-hive-partitioned-generate-submit

make k8s-spark-hive-partitioned-baseline-delete
make k8s-spark-hive-partitioned-baseline-submit-vars RUN_DATE=2026-03-15

make k8s-spark-hive-partitioned-delete
make k8s-spark-hive-partitioned-submit-vars RUN_DATE=2026-03-15

make k8s-spark-hive-partitioned-parity-delete
make k8s-spark-hive-partitioned-parity-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-partitioned-parity -n spark-jobs -w
```
