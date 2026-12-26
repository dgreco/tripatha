# Deploying Tripatha on Kubernetes

This guide covers running Tripatha in production on Kubernetes using the Helm chart in [`deploy/helm/tripatha`](../deploy/helm/tripatha), Prometheus/Grafana observability, OIDC/JWT multi-tenant cell visibility, online checkpoint backups, and Spark bulk loading.

---

## 1. Quick Install (Embedded RocksDB)

```bash
helm install tripatha ./deploy/helm/tripatha \
  --namespace tripatha --create-namespace \
  --set backend=rocksdb \
  --set rocksdb.path=/var/lib/tripatha \
  --set persistence.size=100Gi \
  --set heap=4g \
  --set resources.requests.memory=5Gi \
  --set resources.limits.memory=6Gi
```

> **Heap sizing (GraalVM Native Image):** Set `heap` (`-Xms` = `-Xmx`) to ~70–80% of the pod memory limit so RocksDB's native off-heap block cache and OS page cache have headroom without triggering OOMKill.

Verify rollout:

```bash
kubectl -n tripatha rollout status statefulset/tripatha
kubectl -n tripatha port-forward svc/tripatha 8080:8080
curl -fsS http://localhost:8080/health
```

---

## 2. Distributed Backends (Accumulo & HBase)

For multi-replica stateless SPARQL query pods over a distributed Accumulo or HBase cluster, set `backend=accumulo` or `backend=hbase` and scale `replicaCount`:

```bash
kubectl -n tripatha create secret generic tripatha-accumulo \
  --from-literal=password="$TRIPATHA_ACCUMULO_PASSWORD"

helm upgrade --install tripatha ./deploy/helm/tripatha \
  --namespace tripatha \
  --set backend=accumulo \
  --set replicaCount=3 \
  --set accumulo.instance=tripatha \
  --set accumulo.zookeepers="zk-0.zk:2181,zk-1.zk:2181,zk-2.zk:2181" \
  --set accumulo.user=tripatha_ro \
  --set accumulo.existingSecret=tripatha-accumulo
```

For HBase:

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha \
  --namespace tripatha \
  --set backend=hbase \
  --set replicaCount=3 \
  --set hbase.zookeepers="zk-0.zk:2181,zk-1.zk:2181,zk-2.zk:2181" \
  --set hbase.znodeParent="/hbase"
```

---

## 3. Multi-Tenant Cell Visibility & OIDC / JWT

Tripatha enforces cell-level boolean visibility expressions (`TENANT_A`, `TENANT_A&SECRET`, `TENANT_A|TENANT_B`) natively inside RocksDB, Accumulo, and HBase. Map OIDC/JWT claims directly to per-request authorizations and default write visibility:

```yaml
# values-oidc.yaml
tripatha:
  sparql:
    auditLog: true
    jwt:
      enabled: true
      issuer: "https://idp.example.com/realms/tripatha"
      jwksUri: "https://idp.example.com/realms/tripatha/protocol/openid-connect/certs"
      audience: "tripatha-sparql"
      principalClaim: "sub"
      authorizationsClaim: "tripatha_auths"
      defaultVisibilityClaim: "tripatha_visibility"
      rolesClaim: "roles"
      adminRoles: ["tripatha-admin"]
```

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha -n tripatha -f values-oidc.yaml
```

Alternatively, supply static multi-tenant API keys via a Kubernetes `Secret` referenced by `tripatha.sparql.existingApiKeysConfigSecret` (see [`examples/multi-tenant-apikeys.yaml`](../examples/multi-tenant-apikeys.yaml)).

---

## 4. Observability (Prometheus, Grafana & Alerts)

Enable the `ServiceMonitor` for `kube-prometheus-stack`:

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha \
  --namespace tripatha \
  --set serviceMonitor.enabled=true \
  --set serviceMonitor.interval=15s
```

- **Grafana dashboard:** import [`deploy/monitoring/grafana/dashboards/tripatha.json`](../deploy/monitoring/grafana/dashboards/tripatha.json) (active queries, QPS, p50/p95/p99 latency, status breakdown, heap used/max, slow queries, 503 rejections, result cache hits, and backup status).
- **Alerting rules:** load [`deploy/monitoring/alerts.yml`](../deploy/monitoring/alerts.yml) into Prometheus or a `PrometheusRule` CRD (`TripathaEndpointDown`, `TripathaHighQueryErrorRate`, `TripathaQueryRejections`, `TripathaSlowQueries`, `TripathaHighHeapUsage`, `TripathaBackupFailure`).

---

## 5. Online Checkpoints & Scheduled Backups (RocksDB)

Enable the built-in `CronJob` (`POST /admin/backup`) for zero-downtime hard-linked RocksDB checkpoints with automatic retention pruning:

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha \
  --namespace tripatha \
  --set tripatha.sparql.backupDir=/var/lib/tripatha/backups \
  --set tripatha.sparql.backupRetain=7 \
  --set backupCronJob.enabled=true \
  --set backupCronJob.schedule="0 2 * * *"
```

For logical N-Quads exports from a snapshot or PVC, use the offline CLI:

```bash
tripatha dump --rocksdb-path /var/lib/tripatha --out /backups/export.nq.gz
```

---

## 6. ACID Transactions

Enable opt-in ACID transactions (`txlog` WAL + graph/subject OCC + RocksDB `Snapshot` / cluster seqlock consistent reads):

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha \
  --namespace tripatha \
  --set tripatha.tx.enabled=true \
  --set tripatha.tx.locking=graph \
  --set tripatha.tx.conflictRetries=3
```

---

## 7. Bulk Loading with Spark on Kubernetes (Accumulo)

For billion-triple Accumulo loads, see [`tripatha.spark/k8s/`](../tripatha.spark/k8s/) for standalone Spark manifests running `tripatha.spark-<version>-job.jar` on `eclipse-temurin:25-jre`.

---

## 8. End-to-End `kind` Integration Test

Run the automated Helm + Kubernetes smoke test against a local [`kind`](https://kind.sigs.k8s.io/) cluster (creates cluster, installs chart, verifies `/health`, `/metrics`, `INSERT DATA`, `SELECT`, and `/sparql/validate`, and tears down):

```bash
./deploy/helm/kind-smoke-test.sh
```

Options:
- `--image ghcr.io/dgreco/tripatha:latest` (default)
- `--tag v1.2.28`
- `--keep` (keep the `kind` cluster running after the test for inspection)
