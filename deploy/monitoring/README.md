# Tripatha Monitoring Stack (Prometheus + Grafana)

One-command local or production monitoring stack pairing the multi-arch Tripatha container (`ghcr.io/dgreco/tripatha`) with Prometheus scraping `GET /metrics`, turnkey alerting rules (`alerts.yml`), and a pre-provisioned Grafana dashboard (`grafana/dashboards/tripatha.json`).

## Start

```bash
cd deploy/monitoring
docker compose up -d
```

- **Tripatha SPARQL UI & Endpoint:** <http://localhost:8080/>
- **Prometheus:** <http://localhost:9090/> (includes alerting rules from `alerts.yml`)
- **Grafana:** <http://localhost:3000/> (`admin` / `tripatha`, opens directly to the **Tripatha SPARQL Server** dashboard)

To import into an existing Grafana instance, upload `deploy/monitoring/grafana/dashboards/tripatha.json` directly via **Dashboards → Import**.

## Dashboard Panels

- **Active Queries** (`tripatha_active_queries`)
- **Query Rate (1m)** (`rate(tripatha_queries_total[1m])`)
- **Heap Used & Heap Memory Used vs Max** (`tripatha_jvm_memory_used_bytes`, `tripatha_jvm_memory_max_bytes`)
- **Process Uptime** (`tripatha_process_uptime_seconds`)
- **SPARQL Query Latency Percentiles p50 / p95 / p99** (`tripatha_query_duration_seconds_bucket`)
- **Queries & Updates by Status** & **Cumulative Requests** (`ok`, `error`, `timeout`, `cancelled`)
- **Guardrails & Slow Queries** (`tripatha_slow_queries_total`, `tripatha_queries_rejected_total`)
- **SPARQL Result Cache** (`tripatha_result_cache_requests_total{outcome="hit|miss"}`)
- **Online Checkpoint Backups** (`tripatha_backups_total{status="ok|error"}`)

## Alerting Rules (`alerts.yml`)

- `TripathaEndpointDown` (critical): scrape target unreachable for > 1m
- `TripathaHighQueryErrorRate` (warning): error + timeout rate > 5% over 5m
- `TripathaQueryRejections` (warning): HTTP 503 concurrency guardrail rejections
- `TripathaSlowQueries` (warning): sustained slow-query rate > 0.1/s
- `TripathaHighHeapUsage` (warning): heap utilization > 85% for 5m
- `TripathaBackupFailure` (critical): any online checkpoint backup error
