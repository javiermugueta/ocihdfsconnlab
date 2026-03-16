# OCI Runtime Environments for Cloudera-Like Jobs

## Target options

1. OCI Data Flow (serverless Spark)
- Best for batch Spark workloads without cluster operations.
- Natural integration with OCI Object Storage.

2. OCI Big Data Service (managed Hadoop/Spark)
- Suitable for teams that need a cluster-like operating model close to Cloudera.
- Supports progressive migration of existing jobs and tooling.

3. OCI Container Engine for Kubernetes (OKE) + Spark Operator
- Flexible option for a unified platform and declarative deployments.
- Requires higher operational maturity.

4. Compute + self-managed Hadoop/Spark
- Maximum control, lowest abstraction.
- Higher operational cost; useful for special cases.

## Quick mapping: Cloudera -> OCI

- Spark on YARN -> Data Flow or BDS Spark/YARN
- Hive on HDFS -> Hive/Spark SQL tables on OCI Object Storage
- Classic MapReduce -> Spark equivalent or temporary MR on BDS
- Scheduler/orchestration -> OCI Data Integration, Airflow, Jenkins, etc.

## Recommended phases

1. Phase 0: reproducible local lab (this repo)
- Validate basic HDFS/OCI connectivity and semantics.

2. Phase 1: low-risk Spark job migration
- Run dual-read/dual-write and measure performance.

3. Phase 2: Hive workloads and SQL pipelines
- Migrate partitioned datasets and validate metastore/table behavior.

4. Phase 3: deprecate legacy HDFS paths
- Remove dependencies on on-prem/Cloudera storage infrastructure.
