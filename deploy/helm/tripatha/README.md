# Tripatha Helm Chart

Deploys the multi-arch Tripatha SPARQL 1.1/1.2 server (`ghcr.io/dgreco/tripatha`) on Kubernetes with embedded RocksDB (single-replica `StatefulSet` + PVC), or as stateless replicas in front of Apache Accumulo or Apache HBase.

## Quick Start (Embedded RocksDB)

Install directly from GitHub Container Registry (OCI) without cloning the repository:

```bash
helm install tripatha oci://ghcr.io/dgreco/tripatha/charts/tripatha \
  --version 1.1.10 \
  --set persistence.size=50Gi \
  --set heap=2g
```

Or from a local checkout:

```bash
helm install tripatha deploy/helm/tripatha \
  --set persistence.size=50Gi \
  --set heap=2g
```

## Enable Prometheus Scraping

```bash
helm upgrade --install tripatha deploy/helm/tripatha \
  --set serviceMonitor.enabled=true
```

## Accumulo or HBase Backend

```bash
# Accumulo (store password in a Kubernetes Secret first)
kubectl create secret generic tripatha-accumulo --from-literal=password='secret'
helm install tripatha deploy/helm/tripatha \
  --set backend=accumulo \
  --set replicaCount=2 \
  --set accumulo.instance=tripatha \
  --set accumulo.zookeepers=zk:2181 \
  --set accumulo.user=tripatha \
  --set accumulo.existingSecret=tripatha-accumulo

# HBase
helm install tripatha deploy/helm/tripatha \
  --set backend=hbase \
  --set replicaCount=2 \
  --set hbase.zookeepers=zk:2181
```
