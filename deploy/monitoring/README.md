# Tripatha Monitoring Stack (Prometheus + Grafana)

One-command local or production monitoring stack pairing the multi-arch Tripatha container (`ghcr.io/dgreco/tripatha`) with Prometheus scraping `GET /metrics` and a pre-provisioned Grafana dashboard.

## Start

```bash
cd deploy/monitoring
docker compose up -d
```

- **Tripatha SPARQL UI & Endpoint:** <http://localhost:8080/>
- **Prometheus:** <http://localhost:9090/>
- **Grafana:** <http://localhost:3000/> (`admin` / `tripatha`, opens directly to the **Tripatha SPARQL Server** dashboard)

## Dashboard Panels

- **Active Queries** (`tripatha_active_queries`)
- **Query Rate (1m)** (`rate(tripatha_queries_total[1m])`)
- **SPARQL Query Latency Percentiles p50 / p95 / p99** (`tripatha_query_duration_seconds_bucket`)
- **Queries & Updates by Status** (`ok`, `error`, `timeout`, `cancelled`)
- **Heap Memory Used vs Max** (`tripatha_jvm_memory_used_bytes`, `tripatha_jvm_memory_max_bytes`)
- **Process Uptime** (`tripatha_process_uptime_seconds`)
