# Migration Playbook Template: HDFS/YARN to OCI + Spark on Kubernetes

## Purpose

Use this template to migrate:

1. A single application (application-level plan).
2. A portfolio of applications (program-level plan with waves).

The goal is controlled migration with measurable parity, predictable cutover, and rollback safety.

## 1. Application Intake Template

Fill this for each application before implementation.

### 1.1 Metadata

- Application name:
- Business domain / owner:
- Criticality tier (`Tier-0`, `Tier-1`, `Tier-2`):
- Current scheduler:
- Current runtime (`MapReduce`, `Spark`, `Hive`, mixed):
- Source repo / version:
- Run frequency (hourly/daily/on-demand):

### 1.2 Data Contract

- Input paths/tables:
- Output paths/tables:
- Partition strategy:
- Expected record volumes:
- SLA / completion deadline:
- Downstream consumers:

### 1.3 Technical Dependencies

- Hadoop/Spark version:
- Custom libraries:
- External systems (DB/API/queues):
- Security dependencies (Kerberos, keytabs, secrets):

### 1.4 Migration Target Decision

- Storage target: `oci://...`
- Runtime target: `Spark on K8s` (default) or other approved target.
- Orchestration target:
- Observability target (Grafana/Kiali/Prometheus dashboards/alerts):

## 2. Pre-Migration Readiness Checklist

- [ ] Current job runs reproducibly in legacy environment.
- [ ] Baseline output sample is archived for reference.
- [ ] Baseline runtime/resource metrics are captured.
- [ ] OCI bucket/prefix and IAM policies are validated.
- [ ] Secrets strategy approved (no plaintext in repo).
- [ ] Failure/rollback owner identified.

## 3. Implementation Checklist (Per Application)

### 3.1 Storage Migration

- [ ] Replace hardcoded `hdfs://` paths with configurable paths.
- [ ] Add environment-aware path resolver or config mapping.
- [ ] Define OCI temp/output/checkpoint locations.
- [ ] Validate partition and file layout compatibility.

### 3.2 Runtime Migration

- [ ] Port logic to Spark if legacy MR is not viable on YARN+OCI.
- [ ] Package deterministic runtime artifact/image.
- [ ] Define SparkApplication manifest with resource defaults.
- [ ] Configure retries, idempotency, and write mode.

### 3.3 Operability

- [ ] Add logs and run identifiers.
- [ ] Add dashboard and alerts for failures/duration anomalies.
- [ ] Add runbook entries for common failure modes.

## 4. Validation & Acceptance Gates

## Gate A: Functional parity

- [ ] Key count parity.
- [ ] Aggregate parity (sum/count/ratios).
- [ ] Null and edge-case parity.
- [ ] Partition parity.

Pass criteria:

- `0` critical diffs.
- Minor numeric tolerance explicitly documented (if needed).

## Gate B: Operational parity

- [ ] Success rate over N consecutive runs.
- [ ] Runtime within allowed variance.
- [ ] Resource profile within cluster budget.

Pass criteria:

- Meets SLA for consecutive validation window.

## Gate C: Cutover readiness

- [ ] Downstream read path updated and tested.
- [ ] Rollback command tested.
- [ ] On-call handover completed.

Pass criteria:

- Business owner + platform owner sign-off.

## 5. Cutover Procedure Template

1. Freeze non-essential changes for the app.
2. Run final dual-run on same data window.
3. Execute cutover window.
4. Validate post-cutover checks.
5. Keep rollback window active for agreed period.

Post-cutover checks:

- Job success.
- Data freshness.
- Consumer correctness.
- Dashboard/alerts green.

## 6. Rollback Template

Trigger conditions (example):

- Missed SLA for 2 consecutive runs.
- Critical parity break.
- Data corruption risk.

Rollback actions:

1. Redirect scheduler to legacy job.
2. Restore previous output pointer/table location.
3. Notify stakeholders.
4. Open incident and capture root cause.

## 7. Program-Level Migration (Portfolio)

## 7.1 Wave Planning

Recommended waves:

1. Wave 0: low-risk apps (non-critical, simple transformations).
2. Wave 1: medium-risk apps (moderate dependencies).
3. Wave 2: high-criticality apps.
4. Wave 3: complex or cross-domain dependencies.

Wave entry criteria:

- Previous wave parity pass rate above threshold.
- No unresolved critical incidents.

Wave exit criteria:

- Targeted apps pass Gate A/B/C.

## 7.2 Program KPIs

Track weekly:

- Migrated apps / total apps.
- Parity pass rate.
- SLA compliance rate.
- Mean runtime change vs baseline.
- Open critical migration defects.

## 7.3 Governance Cadence

- Weekly migration board:
  - Risks, blockers, go/no-go per wave.
- Daily technical triage during active cutovers.
- Monthly architecture review:
  - Standards, performance, cost trends.

## 8. Artifacts to Keep Per Application

- Intake form.
- Baseline metrics snapshot.
- Migration PRs and manifests.
- Parity report(s).
- Cutover decision record.
- Rollback test evidence.

## 9. Suggested Execution Order in This Repo

1. Create baseline output with `k8s-spark-baseline-submit-vars`.
2. Create migrated output with `k8s-spark-submit` (or vars-based pattern).
3. Run parity with `k8s-spark-parity-submit-vars`.
4. Review SparkApplication status + logs + observability dashboards.
5. Record acceptance decision.
