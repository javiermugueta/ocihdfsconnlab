# Spark on Kubernetes (kind) Runbook

## Scope

This runbook provides a production-like migration path for the banking risk workload:

- Legacy baseline: MapReduce on YARN + HDFS
- Migrated path: Spark on Kubernetes + OCI Object Storage

`kind` is used for local validation only.

## Prerequisites

- `podman`
- `kubectl`
- `kind`
- Java 11+
- Maven 3.8+
- A running `kind` cluster (`kind` context)

Check cluster:

```bash
kubectl config current-context
kubectl get nodes
```

## 1. Build Spark application image

```bash
make spark-k8s-image
```

This builds:

- app jar: `target/ocihdfsconnlab-1.0.0-all.jar`
- container image: `localhost/ocihdfsconnlab-spark:3.5.1`

## 2. Load image into kind

```bash
make kind-load-spark-image
```

## 3. Install Spark Operator (once per cluster)

```bash
make k8s-spark-operator-install
```

Wait for operator:

```bash
kubectl get pods -n spark-operator
```

## 4. Bootstrap namespace and RBAC

```bash
make k8s-spark-bootstrap
```

## 5. Create OCI config/secret manifests

Copy example files and set real values:

- `k8s/spark/core-site.configmap.example.yaml`
- `k8s/spark/oci-api-key.secret.example.yaml`

Apply:

```bash
kubectl apply -f k8s/spark/core-site.configmap.example.yaml
kubectl apply -f k8s/spark/oci-api-key.secret.example.yaml
```

## 6. Submit SparkApplication

```bash
make k8s-spark-submit
```

Track status:

```bash
make k8s-spark-status
kubectl describe sparkapplication banking-risk-oci -n spark-jobs
kubectl logs -n spark-jobs -l component=spark-driver --tail=200
```

## 7. Validate OCI output

The job writes to:

`oci://<bucket>@<namespace>/banking/risk/output_spark/account_daily/dt=<run-date>/`

Validate record counts and sample values against the legacy baseline.

## 8. Run parity validation (legacy vs migrated outputs)

The parity validator compares two output paths and fails if differences are found.

```bash
make k8s-spark-parity-submit
kubectl get sparkapplication banking-risk-parity -n spark-jobs -w
kubectl logs -n spark-jobs banking-risk-parity-driver --tail=200
```

Default comparison in the manifest:

- left: `oci://your-bucket@your-namespace/banking/risk/output/account_daily/dt=2026-03-15`
- right: `oci://your-bucket@your-namespace/banking/risk/output_spark/account_daily/dt=2026-03-15`

Adjust these arguments in
`k8s/spark/sparkapplication-banking-risk-parity.yaml` for your run dates/paths.

Or run with variables (recommended):

```bash
make k8s-spark-baseline-submit-vars RUN_DATE=2026-03-15
make k8s-spark-parity-submit-vars \
  RUN_DATE=2026-03-15 \
  PARITY_LEFT_PATH=oci://your-bucket@your-namespace/banking/risk/output/account_daily/dt=2026-03-15 \
  PARITY_RIGHT_PATH=oci://your-bucket@your-namespace/banking/risk/output_spark/account_daily/dt=2026-03-15
```

## Optional: Scheduled execution

Apply the scheduled job:

```bash
kubectl apply -f k8s/spark/scheduledsparkapplication-banking-risk-oci.yaml
kubectl get scheduledsparkapplications -n spark-jobs
```

## Hive-style SQL migration flow

Use the Hive-like external table example (`BankingCustomerDailyFeaturesHiveSql`) for migration rehearsal:

```bash
make k8s-spark-hive-generate-delete
make k8s-spark-hive-generate-submit
kubectl get sparkapplication banking-hive-generate -n spark-jobs -w

make k8s-spark-hive-baseline-delete
make k8s-spark-hive-baseline-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-baseline -n spark-jobs -w

make k8s-spark-hive-delete
make k8s-spark-hive-submit
kubectl get sparkapplication banking-hive-oci -n spark-jobs -w

make k8s-spark-hive-parity-delete
make k8s-spark-hive-parity-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-parity -n spark-jobs -w
```

Partitioned-table variant (`dt`, `country`):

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

## Monitoring baseline (YARN equivalent)

1. Spark driver/executor logs via `kubectl logs` and centralized logging.
2. Spark UI for each run (operator-managed driver service).
3. SparkApplication CR status (`COMPLETED`, `FAILED`, retries).
4. Cluster resource telemetry via Prometheus/Grafana.

Use your existing Istio/Kiali/Prometheus/Grafana stack:

```bash
make observability-status
make observability-grafana-forward
make observability-kiali-forward
make observability-prometheus-forward
```

Spark Operator metrics are exposed through pod annotations set by
`make k8s-spark-operator-install` and can be scraped by your existing Prometheus jobs.

## Production note

For production scale, use OKE (or managed Spark such as OCI Data Flow).  
`kind` is for local integration validation and migration rehearsals.
