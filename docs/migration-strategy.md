# Migration Strategy: HDFS to OCI Object Storage

## Goal

Define a repeatable approach to migrate data applications that currently depend on HDFS in Cloudera-like environments (Spark, Hive, MapReduce) to OCI Object Storage using `oci-hdfs-connector`, while minimizing functional risk and performance regressions.

## Base assumptions

- Legacy programs use `hdfs://...` paths in code, configs, or Hive tables.
- There is a mix of batch workloads (MapReduce/Spark) and SQL workloads (Hive/Spark SQL).
- Temporary coexistence is required: HDFS and OCI in parallel during transition.

## Migration patterns

1. `Config-first` (no code changes):
- Change `fs.defaultFS` and Hadoop/Hive/Spark properties to redirect to `oci://`.
- Useful for jobs that do not hardcode HDFS paths.

2. `Path abstraction` (minimal code changes):
- Introduce a path resolution layer (`StoragePathResolver`) per environment.
- Enables `hdfs://` -> `oci://` changes via configuration.

3. `Dual-write`:
- Write to HDFS and OCI simultaneously during validation.
- Compare counts, checksums, sizes, and partition layouts.

4. `Dual-read with fallback`:
- Read from OCI first; if it fails, fallback to HDFS.
- Useful for gradual rollouts and fast rollback.

5. `Domain-based cutover`:
- Migrate by datasets/use cases (not by full technology stack).
- Reduces blast radius and simplifies functional validation.

## Technical risks to manage

- Different semantics between filesystem and object storage (rename/list/consistency).
- Legacy Hadoop/Cloudera dependencies colliding with OCI classpath requirements.
- Jobs relying on POSIX-like operations that are inefficient on object storage.
- Tuning differences for small files, parallelism, and commit protocols.

## Success criteria per use case

- Data correctness: 100% parity for defined validations.
- Runtime SLO: acceptable degradation or improvement versus HDFS baseline.
- Operability: reproducible deployment and execution on OCI.
- Reversibility: documented and tested rollback.
