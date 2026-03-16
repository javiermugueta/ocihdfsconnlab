# Real-World Scenario Backlog for New Examples

## Backlog goal

Define new migration-focused examples while keeping current examples as the technical baseline.

## Prioritized scenarios

1. Partitioned Spark ETL (High priority)
- Real case: daily pipeline generating date-based partitions.
- Baseline: read/write on HDFS.
- Migration: output to `oci://bucket@namespace/...` and validate partitions.
- Metrics: total runtime, written volume, small files, listing cost.
- Status: implemented as `BankingCustomerCountryDailyFeaturesHiveSql` + `BankingPartitionedFeaturesParityValidatorSpark`.

2. Hive-style SQL batch (High priority)
- Real case: external Parquet tables.
- Baseline: HDFS paths in metastore.
- Migration: external tables pointing to OCI Object Storage.
- Metrics: query latency, partition compatibility, correctness.
- Status: implemented as `BankingCustomerDailyFeaturesHiveSql` with Spark-on-Kubernetes manifests in `k8s/spark/`.

3. Legacy MapReduce WordCount/Aggregations (Medium priority)
- Real case: legacy jobs not yet migrated to Spark.
- Baseline: MR job on HDFS.
- Migration: OCI input/output with the same job.
- Metrics: throughput, retries, commit errors, result equivalence.

4. Dual-write operational validation (High priority)
- Real case: transition window with cutover risk.
- Baseline: single write to HDFS.
- Migration: writes to both targets + automatic comparator.
- Metrics: record delta, checksums, partition consistency.

5. Dual-read with fallback (Medium priority)
- Real case: domain-based progressive cutover.
- Baseline: HDFS-only readers.
- Migration: OCI first, fallback to HDFS.
- Metrics: fallback rate, stability, latency impact.

## Common template per example

- `00_baseline`: legacy HDFS run.
- `01_migration`: minimal adaptation for OCI.
- `02_validation`: parity and performance checks.
- `03_runbook`: parameters, rollback, and troubleshooting.

## Acceptance criteria per example

- Reproducible script or `make` target.
- Deterministic test data.
- Automatic HDFS vs OCI result comparator.
- Baseline vs migrated metric record.
