# Hive Table Migration Example (HDFS-style to OCI + Spark on Kubernetes)

## Goal

Simulate a realistic legacy Hive batch and migrate it with minimal logic changes:

- Legacy style: external Hive table over HDFS-style location semantics
- Migrated runtime: Spark on Kubernetes
- Migrated storage: OCI Object Storage through `oci-hdfs-connector`

The application is:

- `BankingCustomerDailyFeaturesHiveSql`

It uses SQL DDL/DML patterns that are common in Hive pipelines:

- `CREATE TABLE ... LOCATION ...`
- SQL aggregations over external table data
- deterministic text output for parity checks

## What the app does

Input table schema:

- `txn_id`
- `customer_id`
- `txn_epoch_ms`
- `amount`
- `txn_type` (`DEBIT` or `CREDIT`)
- `country`
- `channel`

Business output (per customer/day):

- transaction count
- net amount (credits minus debits)
- large transaction count
- cross-border transaction count

Output format:

- text lines: `key<TAB>value`
- key: `customer_id|yyyy-MM-dd`
- value: metrics string

## Paths used by default

For `RUN_DATE=2026-03-15`:

- generated input: `oci://your-bucket@your-namespace/banking/hive/input/dt=2026-03-15/transactions.csv`
- baseline output: `oci://your-bucket@your-namespace/banking/hive/output/customer_daily_features/dt=2026-03-15`
- migrated output: `oci://your-bucket@your-namespace/banking/hive/output_spark/customer_daily_features/dt=2026-03-15`

## Kubernetes manifests

- `k8s/spark/sparkapplication-banking-hive-generate.yaml`
- `k8s/spark/sparkapplication-banking-hive-baseline.yaml`
- `k8s/spark/sparkapplication-banking-hive-oci.yaml`
- `k8s/spark/sparkapplication-banking-hive-parity.yaml`

## Runbook

1. Generate input once for the date

```bash
make k8s-spark-hive-generate-delete
make k8s-spark-hive-generate-submit
kubectl get sparkapplication banking-hive-generate -n spark-jobs -w
```

2. Run baseline output (reference output path)

```bash
make k8s-spark-hive-baseline-delete
make k8s-spark-hive-baseline-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-baseline -n spark-jobs -w
```

3. Run migrated output

```bash
make k8s-spark-hive-delete
make k8s-spark-hive-submit
kubectl get sparkapplication banking-hive-oci -n spark-jobs -w
```

4. Validate parity

```bash
make k8s-spark-hive-parity-delete
make k8s-spark-hive-parity-submit-vars RUN_DATE=2026-03-15
kubectl get sparkapplication banking-hive-parity -n spark-jobs -w
kubectl logs -n spark-jobs banking-hive-parity-driver --tail=200
```

## Variables for no-YAML runs

You can override these in `make`:

- `RUN_DATE`
- `OCI_BUCKET`
- `OCI_NAMESPACE`
- `OCI_HIVE_PREFIX`
- `HIVE_BASELINE_OUTPUT_PATH`
- `HIVE_PARITY_LEFT_PATH`
- `HIVE_PARITY_RIGHT_PATH`
- `PARITY_SAMPLE_SIZE`
- `PARITY_FAIL_ON_DIFF`

Example:

```bash
make k8s-spark-hive-baseline-submit-vars \
  RUN_DATE=2026-03-16 \
  OCI_BUCKET=my-bucket \
  OCI_NAMESPACE=my-namespace \
  OCI_HIVE_PREFIX=banking/hive
```

## Partitioned table variant (`dt`, `country`)

The second app simulates migration of a partitioned Hive table:

- app: `BankingCustomerCountryDailyFeaturesHiveSql`
- baseline path: `.../banking/hive-partitioned/partitioned_output/customer_country_daily_features`
- migrated path: `.../banking/hive-partitioned/partitioned_output_spark/customer_country_daily_features`
- parity paths:
  - `.../banking/hive-partitioned/partitioned_output_parity_flat/customer_country_daily_features`
  - `.../banking/hive-partitioned/partitioned_output_spark_parity_flat/customer_country_daily_features`
- parity app: `BankingRiskOutputParityValidatorSpark`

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
kubectl logs -n spark-jobs banking-hive-partitioned-parity-driver --tail=200
```
