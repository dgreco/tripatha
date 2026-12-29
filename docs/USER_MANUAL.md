<!--
Copyright 2026 David Greco

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Tripatha User Manual

This manual is the operator and developer guide for running, securing, loading, querying, and operating **Tripatha** across single-node RocksDB, Apache Accumulo, and Apache HBase.

- For architecture internals, physical key layouts, and query optimizer design, see [ARCH.md](ARCH.md).
- For runnable Java 25, YAML, and `curl` recipes, see [examples/](../examples/).
- For benchmark methodology and measured figures, see [PERFORMANCE-REVIEW.md](../PERFORMANCE-REVIEW.md).

## Contents

1. [Deployment Modes & Quickstart](#1-deployment-modes--quickstart)
2. [Choosing and Configuring a Storage Backend](#2-choosing-and-configuring-a-storage-backend)
3. [SPARQL 1.1 / 1.2 & HTTP API Reference](#3-sparql-11--12--http-api-reference)
4. [Multi-Tenant API Keys & Cell-Level Visibility Isolation](#4-multi-tenant-api-keys--cell-level-visibility-isolation)
5. [Full-Text Search, GeoSPARQL, Inference & RDF 1.2](#5-full-text-search-geosparql-inference--rdf-12)
6. [Federated Queries (`SERVICE` / `SERVICE SILENT`)](#6-federated-queries-service--service-silent)
7. [Production Operations: Audit Logging, Backups, Compaction & Metrics](#7-production-operations-audit-logging-backups-compaction--metrics)
8. [Bulk Loading at Scale (`tripatha.loader` & `tripatha.spark`)](#8-bulk-loading-at-scale-tripathaloader--tripathaspark)
9. [Tuning & Troubleshooting](#9-tuning--troubleshooting)

---

## 1. Deployment Modes & Quickstart

Tripatha ships in four deployment forms using the exact same query engine and storage SPI:

| Form | Best For | Artifact / Entry Point |
|---|---|---|
| **Standalone Native Executable** | Single-node production (sub-second startup, ~20–220 MB RSS, embedded RocksDB, GraalVM 25 PGO) | `tripatha-standalone-<os>-<arch>` (GitHub Release) or `tripatha.standalone/target/tripatha` |
| **Container / Kubernetes Helm** | Cloud-native single-node (RocksDB PVC) or stateless cluster endpoints (Accumulo / HBase) | `ghcr.io/dgreco/tripatha:<version>` and [deploy/helm/tripatha/](../deploy/helm/tripatha/) |
| **Spring Boot JVM Endpoint** | Accumulo 2.1 or HBase 2.6/3.0 clusters, custom JVM flags | `tripatha.sparql/target/tripatha.sparql-<version>.jar` |
| **Embedded Java 25 Library** | In-process RDF 1.2 Sail inside your Java application | `org.tripatha:tripatha.sail` + `org.tripatha:tripatha.rocksdb` ([example](../examples/embedded-rocksdb/)) |

### 1.1 Run the Standalone Native Executable (RocksDB)

Always pass `-Xms` equal to `-Xmx` on the GraalVM Native Image executable so Serial GC sizes the young generation properly:

```bash
./tripatha -Xms2g -Xmx2g \
  --server.port=8080 \
  --tripatha.backend=rocksdb \
  --tripatha.rocksdb.path=./my-store \
  --tripatha.entity-index=true \
  --tripatha.text-index=true \
  --tripatha.geo-index=true
```

Then open:
- **YASGUI Query Workbench:** `http://localhost:8080/` (includes **Table**, interactive **RDF 1.2 Graph** explorer with right-click node/edge expansion, **Map**, **Chart**, and live **Trace**)
- **Interactive OpenAPI 3.1 Docs:** `http://localhost:8080/docs`
- **Health / Readiness / Metrics:** `http://localhost:8080/health`, `/ready`, `/metrics`

### 1.2 Run with Docker

```bash
docker run --rm -p 8080:8080 -v tripatha-data:/data/tripatha \
  ghcr.io/dgreco/tripatha:1.1.16 \
  -Xms2g -Xmx2g \
  --tripatha.backend=rocksdb \
  --tripatha.rocksdb.path=/data/tripatha \
  --tripatha.entity-index=true
```

### 1.3 Install with Homebrew (macOS / Linux) & Language Quickstarts

A ready-to-tap Homebrew formula ships at [`deploy/homebrew/tripatha.rb`](../deploy/homebrew/tripatha.rb) (and each GitHub Release attaches a checksum-pinned `tripatha.rb`):

```bash
brew install --formula ./deploy/homebrew/tripatha.rb
tripatha -Xms1g -Xmx1g --tripatha.rocksdb.path=./store
```

Runnable client examples in [`examples/`](../examples/):
- **Remote Java 25 + RDF4J 6.1 (`SPARQLRepository`):** [`examples/rdf4j-remote/`](../examples/rdf4j-remote/) (zero Tripatha client jars; connects remotely to a standalone Tripatha instance with Bearer auth, SPARQL 1.2 updates/queries, RDF 1.2 provenance, hybrid text+geo, and `stats:approxInstances`)
- **Embedded Java 25 Sail + RocksDB:** [`examples/embedded-rocksdb/`](../examples/embedded-rocksdb/)
- **Python 3 + RDF 1.2 GraphRAG + PySpark (`O12`):** [`examples/python/tripatha_quickstart.py`](../examples/python/tripatha_quickstart.py), [`examples/python/graphrag_provenance.py`](../examples/python/graphrag_provenance.py), and [`examples/python/pyspark_graph_analytics.py`](../examples/python/pyspark_graph_analytics.py)
- **TypeScript (Node 22+ native `fetch`):** [`examples/typescript/quickstart.ts`](../examples/typescript/quickstart.ts)

### 1.4 Deploy on Kubernetes with Helm

```bash
helm install tripatha ./deploy/helm/tripatha \
  --set backend=rocksdb \
  --set heap=2g \
  --set persistence.size=50Gi \
  --set tripatha.sparql.resultCacheMb=128 \
  --set tripatha.sparql.auditLog=true
```

---

## 2. Choosing and Configuring a Storage Backend

### 2.1 Embedded RocksDB (`--tripatha.backend=rocksdb`)
- Single-process, local NVMe/SSD directory (`--tripatha.rocksdb.path=/data/tripatha`).
- Zero external dependencies; ideal from thousands to tens of millions of triples on one host.
- Supports online zero-downtime hot backups (`POST /admin/backup`), cell-level visibility labels, entity/text/geo indexes, and `POST /admin/compact`.

### 2.2 Apache Accumulo 2.1 (`--tripatha.backend=accumulo`)
- Distributed horizontal scale across tablet servers (tested up to 1B+ triples, designed toward 10^12).
- Configure via `--tripatha.accumulo.client-properties=/path/to/accumulo-client.properties` or explicit flags (`--tripatha.accumulo.instance`, `--tripatha.accumulo.zookeepers`, `--tripatha.accumulo.user`, and `TRIPATHA_ACCUMULO_PASSWORD` env var).
- Optional `--tripatha.accumulo.scan-consistency=eventual` routes reads to Accumulo 2.1 ScanServers.
- Accumulo automatically uses up to eight scanner threads for large subject lookups and up to four for other lookup batches. To pin the query scanner count, set `--tripatha.accumulo.scanner-threads=4` (or `2` for the previous default). This also works with a client properties file. The separate `tripatha.join-lookup-threads` setting controls how Tripatha divides large batches into chunks.
- Deploy `tripatha.accumulo.iterators` onto tablet servers for server-side entity-index intersection (`O23`) and range counting (`O26`).

### 2.3 Apache HBase 2.6 / 3.0 (`--tripatha.backend=hbase`)
- Distributed horizontal scale on HBase with `VisibilityController` for cell-level labels.
- Configure via `--tripatha.hbase.site=/etc/hbase/conf/hbase-site.xml` or `--tripatha.hbase.conf[hbase.zookeeper.quorum]=...`.
- Counter mode: `coprocessor` (default, using `tripatha.hbase.coprocessor`'s `CounterObserver`, `IntersectionEndpoint`, and `RangeCountEndpoint`) or `increment` (no coprocessor required).
- Register visibility labels once using `tripatha.loader/run.sh labels`.

---

## 3. SPARQL 1.1 / 1.2 & HTTP API Reference

| Endpoint | Method(s) | Purpose |
|---|---|---|
| `/sparql` | `GET`, `POST` | SPARQL 1.1/1.2 Query (`application/sparql-query`, form, or `?query=`) and Update (`application/sparql-update` or `update=`). `GET /sparql` without `query` + RDF `Accept` returns W3C Service Description. |
| `/sparql/service-description` | `GET` | W3C SPARQL 1.1 Service Description RDF (Turtle, JSON-LD, RDF/XML, N-Triples). |
| `/sparql/data` | `POST` | High-throughput streaming bulk RDF ingest (50,000-triple `CounterBatch` batches). Accepts N-Triples, N-Quads, Turtle, TriG, RDF/XML, JSON-LD; supports `Content-Encoding: gzip`, `?graph=`, `?visibility=`, `?base=`. |
| `/sparql/graph-store` | `GET`, `HEAD`, `POST`, `PUT`, `DELETE` | W3C SPARQL 1.1 Graph Store Protocol (`?default` or `?graph=<iri>`). |
| `/sparql/validate` | `POST` | W3C SHACL validation against all visible data, `?default`, or `?graph=<iri>`. Returns `sh:ValidationReport` + `X-SHACL-Conforms: true\|false`. |
| `/sparql/explain` | `GET`, `POST` | Runs the full optimizer pipeline without scanning storage; returns `text/plain` or `application/json` annotated query plan. |
| `/sparql/trace/{id}` | `GET` | Server-Sent Events (SSE) stream of storage scans and join steps for requests carrying `trace={id}`. |
| `/sparql/cancel/{id}` | `POST` | Cancels an in-flight traced query cleanly across threads. |
| `/docs` & `/openapi.yaml` | `GET` | Self-hosted interactive OpenAPI 3.1 explorer and spec. |
| `/health`, `/ready`, `/metrics` | `GET` | Liveness probe, readiness probe, and Prometheus metrics (exempt from API-key auth). |
| `/admin/backups`, `/admin/backup` | `GET`, `POST` | List and trigger online RocksDB Checkpoint hot backups with retention pruning. |
| `/admin/compact` | `POST` | Flush and compact every existing store table (`?wait=true\|false`). |

### Supported Content Types
- **SELECT / ASK results:** `application/sparql-results+json`, `application/sparql-results+xml`, `text/csv`, `text/tab-separated-values`
- **CONSTRUCT / DESCRIBE / Graph Store / Ingest:** `text/turtle`, `application/n-triples`, `application/n-quads`, `application/trig`, `application/rdf+xml`, `application/ld+json`

---

## 4. Multi-Tenant API Keys & Cell-Level Visibility Isolation

Tripatha enforces **cryptographic-grade multi-tenant data isolation inside the storage layer itself** by mapping named HTTP API keys directly onto Tripatha's native cell-level visibility engine (RocksDB, Accumulo, and HBase). Unlike application-layer graph partitioning, every individual triple (and every derived `spo`, `po`, `osp`, `text`, `geo`, and `entity` index cell) carries its own boolean visibility expression, so two tenants can even safely annotate the **same subject IRI** in the **same named graph** without ever seeing each other's triples.

### 4.1 End-to-End Request Lifecycle

```mermaid
flowchart TD
    Req["HTTP Request<br/>Authorization: Bearer &lt;secret&gt;<br/>or X-API-Key: &lt;secret&gt;"] --> Bypass{"/health, /ready,<br/>/metrics, /docs,<br/>UI assets?"}
    Bypass -- Yes --> Public["Allow without API key"]
    Bypass -- No --> Auth["EndpointSecurityConfig<br/>Constant-time full scan across<br/>api-key + api-keys.*"]
    Auth -- No match --> R401["401 Unauthorized"]
    Auth -- Match --> Principal["Attach ApiKeyPrincipal<br/>(name, auths, defaultVisibility,<br/>readOnly, allowRequestVisibility, allowAdmin)"]
    Principal --> Admin{"Path starts with<br/>/admin/**?"}
    Admin -- "Yes & !allowAdmin" --> R403A["403 Forbidden<br/>(Admin requires allow-admin=true)"]
    Admin -- "No or allowAdmin" --> Eff["ApiKeyPrincipal.effectiveSettings()<br/>Narrow base Sparql settings"]
    Eff --> Write{"Mutating request?<br/>(UPDATE / ingest / GSP write / compact)"}
    Write -- "Yes & eff.readOnly" --> R403W["403 Forbidden<br/>(API key is read-only)"]
    Write -- "Yes & writable" --> Stamp["Resolve write visibility:<br/>?visibility= (if allowed)<br/>else tenant default-visibility<br/>else endpoint default-visibility"]
    Write -- "No (Read)" --> Narrow["Resolve read auths:<br/>?auths= must be subset of<br/>tenant authorizations (else 403)"]
    Narrow --> Cache["QueryResultCache<br/>CacheKey includes effective auths<br/>(zero cross-tenant bleed)"]
    Cache --> Store["Per-connection Store scan<br/>Cell visibility evaluated natively<br/>by RocksDB / Accumulo / HBase"]
    Stamp --> Store
    Store --> Audit["AuditLogger<br/>Single-line JSON record with<br/>principal, op, auths, status, elapsedMs"]
```

### 4.2 Complete Configuration Schema

Multi-tenant API keys are declared under `tripatha.sparql.api-keys.<principal-name>.*`. Each entry defines one named caller identity:

| Property | Type | Default | Description |
|---|---|---|---|
| `tripatha.sparql.api-keys.<name>.secret` | `String` | *(required)* | Shared secret presented in `Authorization: Bearer <secret>` or `X-API-Key: <secret>`. Must be non-blank. Never logged. |
| `tripatha.sparql.api-keys.<name>.authorizations` | `List<String>` | `[]` | Maximum set of visibility labels this tenant may read. **Must be a subset of `tripatha.sparql.authorizations`** (validated at startup). Empty (`[]`) means the tenant can read only unlabeled cells. |
| `tripatha.sparql.api-keys.<name>.default-visibility` | `String` | `""` | Boolean visibility expression (e.g., `ACME`, `ACME&CONFIDENTIAL`, `ACME\|AUDIT`) automatically stamped onto **every** statement written by this tenant via SPARQL Update (`POST /sparql`), streaming bulk ingest (`POST /sparql/data`), and W3C Graph Store (`POST`/`PUT /sparql/graph-store`). Empty inherits `tripatha.sparql.default-visibility`. |
| `tripatha.sparql.api-keys.<name>.read-only` | `boolean` | `false` | When `true`, rejects all mutations (SPARQL Update, `/sparql/data`, GSP `POST`/`PUT`/`DELETE`, `/admin/compact`) with HTTP `403`, and omits `sd:SPARQL11Update` from W3C Service Description. Note: global `tripatha.sparql.read-only=true` is never relaxed by a tenant key. |
| `tripatha.sparql.api-keys.<name>.allow-request-visibility` | `boolean` | `false` | Whether this tenant may pass `?visibility=<expr>` on writes to override its `default-visibility`. Keep `false` for normal tenants so they cannot label data into another tenant's namespace! |
| `tripatha.sparql.api-keys.<name>.allow-admin` | `boolean` | `false` | Whether this tenant may invoke `/admin/**` endpoints (`/admin/backups`, `/admin/backup`, `/admin/compact`). **Defaults to `false`** (least privilege). |

### 4.3 Startup Validation & Fail-Closed Guarantees

Tripatha validates the entire multi-tenant configuration **before opening the storage backend or binding the HTTP port** (`RyaProperties`):
1. **Blank names or secrets rejected:** Every key entry must have a non-blank `<name>` and non-blank `secret`.
2. **Authorization ceiling enforced:** Every label listed in `api-keys.<name>.authorizations` must exist in the endpoint's top-level `tripatha.sparql.authorizations`. If any tenant references an undeclared label, startup aborts with `IllegalArgumentException`. On HBase, startup additionally verifies via the canary table that the storage account holds all configured authorizations.
3. **Visibility grammar validated:** Every non-empty `default-visibility` expression is parsed with `VisibilityExpression.parse(...)` at startup (enforcing explicit parentheses when mixing `&` and `|`, e.g., `A&(B|C)` is valid while ambiguous `A&B|C` fails fast).
4. **Constant-time full-scan authentication:** `EndpointSecurityConfig` checks the incoming credential against **every** configured key using `MessageDigest.isEqual` without short-circuiting early, preventing timing side channels that could leak key ordering or count.
5. **Coexistence with legacy `tripatha.sparql.api-key`:** If the single-key property `tripatha.sparql.api-key` is also configured alongside `api-keys.*`, it continues to work as principal `"default"` inheriting base endpoint settings (including `allow-admin: true`). When neither `api-key` nor `api-keys` is set, the endpoint runs in unauthenticated mode (principal `"anonymous"` in audit logs).

### 4.4 Read Isolation, Write Stamping, and Cache Isolation

- **Automatic write stamping across every write path:** When tenant `acme` (configured with `default-visibility: ACME`, `allow-request-visibility: false`) executes:
  - `POST /sparql` (`INSERT DATA` / `DELETE/INSERT`),
  - `POST /sparql/data` (streaming bulk N-Triples/Turtle/N-Quads/JSON-LD), or
  - `POST` / `PUT /sparql/graph-store` (Graph Store Protocol),
  every written statement is stamped with `ACME` across `spo`, `po`, `osp`, `text`, `geo`, and `entity`. Attempting to pass `?visibility=GLOBEX` returns `403 Forbidden`.
- **Read narrowing (`?auths=`):** A tenant with `authorizations: [PUBLIC, ACME]` reads with `PUBLIC,ACME` by default. It may narrow a single request via `?auths=PUBLIC` (200 OK) or `?auths=` (unlabeled cells only), but requesting any label outside its own authorizations (e.g., `?auths=GLOBEX`) immediately returns `403 Forbidden` before acquiring a Sail connection.
- **Zero cross-tenant cache bleed:** When `tripatha.sparql.result-cache-mb > 0`, `QueryResultCache.CacheKey` includes the request's canonical effective `authorizations` list alongside the query string, `Accept` header, and dataset graphs. If `acme` and `globex` execute the exact same SPARQL query string, they hit completely separate cache entries and can never observe each other's cached results.
- **Role-aware W3C Service Description:** `GET /sparql/service-description` (and `GET /sparql` with `Accept: text/turtle`) evaluates the authenticated tenant's effective settings: read-only keys do not see `sd:SPARQL11Update`, and listed `sd:namedGraph` IRIs reflect only graphs visible under the tenant's authorizations.
- **Audit attribution:** Every request logged by `AuditLogger` (`tripatha.sparql.audit-log=true`) records `"principal":"<name>"` (e.g., `"acme"`), `"auths":["PUBLIC","ACME"]`, `"op"`, `"status"`, `"cache"`, `"elapsedMs"`, and a sanitized query/operation snippet — **never** the API key secret.

### 4.5 Complete Multi-Tenant Configuration Example

Save as `application-apikeys.yaml` (see [examples/multi-tenant-apikeys.yaml](../examples/multi-tenant-apikeys.yaml)):

```yaml
tripatha:
  backend: rocksdb
  rocksdb:
    path: /data/tripatha
  entity-index: true
  text-index: true
  geo-index: true
  sparql:
    authorizations: [PUBLIC, ACME, GLOBEX, OPS]
    result-cache-mb: 128
    audit-log: true
    backup-dir: /data/backups
    backup-retain: 7
    api-keys:
      acme:
        secret: "${ACME_API_KEY}"
        authorizations: [PUBLIC, ACME]
        default-visibility: "ACME"
      globex:
        secret: "${GLOBEX_API_KEY}"
        authorizations: [PUBLIC, GLOBEX]
        default-visibility: "GLOBEX"
      analyst-ro:
        secret: "${ANALYST_API_KEY}"
        authorizations: [PUBLIC]
        read-only: true
      platform-ops:
        secret: "${OPS_API_KEY}"
        authorizations: [PUBLIC, ACME, GLOBEX, OPS]
        default-visibility: "PUBLIC"
        allow-request-visibility: true
        allow-admin: true
```

Launch with:

```bash
./tripatha -Xms2g -Xmx2g \
  --spring.config.additional-location=file:./application-apikeys.yaml
```

Verify isolation with `curl`:

```bash
# 1. Platform ops loads shared PUBLIC data
curl -X POST http://localhost:8080/sparql/data \
  -H "Authorization: Bearer $OPS_API_KEY" \
  -H "Content-Type: application/n-triples" \
  --data '<urn:doc:shared> <urn:title> "Shared Catalog" .'

# 2. Acme writes private data (auto-stamped ACME)
curl -X POST http://localhost:8080/sparql \
  -H "X-API-Key: $ACME_API_KEY" \
  -H "Content-Type: application/sparql-update" \
  --data 'INSERT DATA { <urn:doc:acme1> <urn:title> "Acme Roadmap" }'

# 3. Globex writes private data (auto-stamped GLOBEX)
curl -X POST http://localhost:8080/sparql/data \
  -H "X-API-Key: $GLOBEX_API_KEY" \
  -H "Content-Type: application/n-triples" \
  --data '<urn:doc:globex1> <urn:title> "Globex Forecast" .'

# 4. Acme sees ONLY Shared Catalog + Acme Roadmap (never Globex Forecast)
curl -G http://localhost:8080/sparql \
  -H "X-API-Key: $ACME_API_KEY" \
  -H "Accept: application/sparql-results+json" \
  --data-urlencode 'query=SELECT ?s ?t WHERE { ?s <urn:title> ?t } ORDER BY ?t'

# 5. Analyst tries to write -> 403 Forbidden
curl -i -X POST http://localhost:8080/sparql \
  -H "X-API-Key: $ANALYST_API_KEY" \
  -H "Content-Type: application/sparql-update" \
  --data 'INSERT DATA { <urn:x> <urn:title> "Blocked" }'

# 6. Acme tries to call /admin/compact -> 403 Forbidden
curl -i -X POST http://localhost:8080/admin/compact -H "X-API-Key: $ACME_API_KEY"

# 7. Platform ops compacts all tables -> 200 OK
curl -X POST "http://localhost:8080/admin/compact?wait=true" \
  -H "Authorization: Bearer $OPS_API_KEY"
```

### 4.6 Deploying Multi-Tenant API Keys on Kubernetes (Helm)

Never put API key secrets inline in `values.yaml` or container CLI arguments. Instead, create a Kubernetes Secret holding the Spring YAML file and reference it via `tripatha.sparql.existingApiKeysConfigSecret`:

```bash
kubectl create secret generic tripatha-apikeys \
  --from-file=application.yaml=./examples/multi-tenant-apikeys.yaml

helm upgrade --install tripatha ./deploy/helm/tripatha \
  --set 'tripatha.sparql.authorizations=PUBLIC\,ACME\,GLOBEX\,OPS' \
  --set tripatha.sparql.existingApiKeysConfigSecret=tripatha-apikeys \
  --set tripatha.sparql.auditLog=true
```

The StatefulSet mounts `tripatha-apikeys` read-only at `/etc/tripatha/apikeys/application.yaml` and passes `--spring.config.additional-location=optional:file:/etc/tripatha/apikeys/application.yaml`.

### 4.7 Enterprise OIDC / JWT Bearer Authentication (`tripatha.sparql.jwt.*`)

For SSO / IdP integration (Keycloak, Auth0, Okta, Microsoft Entra ID, Dex), Tripatha verifies **RS256/RS384/RS512** and **ES256/ES384/ES512** JWTs using pure JDK cryptography (zero extra dependencies, 100% GraalVM Native Image compatible) against a cached HTTP/HTTPS or `file://` JWKS endpoint with automatic key-rotation refetch on unknown `kid`.

JWT authentication **coexists seamlessly** with `tripatha.sparql.api-keys.*`: three-segment `Authorization: Bearer <header.payload.sig>` tokens route through `JwtAuthenticator`, while static secrets continue matching `api-keys.*` in constant time.

| Property | Default | Description |
|---|---|---|
| `tripatha.sparql.jwt.enabled` | `false` | Enable OIDC/JWT Bearer token verification. |
| `tripatha.sparql.jwt.jwks-uri` | `""` | HTTP/HTTPS or `file://` JWKS endpoint URL (required when enabled). |
| `tripatha.sparql.jwt.issuer` | `""` | Expected `iss` claim (exact match; empty skips check). |
| `tripatha.sparql.jwt.audience` | `""` | Expected `aud` claim (matches string or array element; empty skips check). |
| `tripatha.sparql.jwt.principal-claim` | `sub` | Claim recorded in `AuditLogger` as `"jwt:<sub>"`. |
| `tripatha.sparql.jwt.authorizations-claim` | `tripatha_auths` | Claim holding visibility labels (JSON string array or comma/space-separated string). **Always clamped to the intersection with `tripatha.sparql.authorizations`** so an IdP claim can never escalate privileges. |
| `tripatha.sparql.jwt.default-visibility-claim` | `tripatha_visibility` | Optional claim stamping a visibility expression onto writes (validated with `VisibilityExpression.parse`). |
| `tripatha.sparql.jwt.roles-claim` | `roles` | Claim holding caller roles (JSON array or comma/space-separated string). |
| `tripatha.sparql.jwt.read-only-roles` | `[]` | Roles forced into read-only mode (HTTP 403 on mutations). |
| `tripatha.sparql.jwt.admin-roles` | `[tripatha-admin]` | Roles permitted to call `/admin/**` (`/admin/backup`, `/admin/compact`). |
| `tripatha.sparql.jwt.default-read-only` | `false` | When `true`, non-admin JWT callers are read-only by default. |
| `tripatha.sparql.jwt.jwks-cache-ttl` | `10m` | JWKS cache TTL; unknown `kid` triggers a rate-limited immediate refresh. |
| `tripatha.sparql.jwt.clock-skew` | `30s` | Allowed clock skew for `exp` / `nbf` validation. |

Helm deployment example:

```bash
helm upgrade --install tripatha ./deploy/helm/tripatha \
  --set 'tripatha.sparql.authorizations=PUBLIC\,TENANT_A\,TENANT_B' \
  --set tripatha.sparql.jwt.enabled=true \
  --set tripatha.sparql.jwt.issuer=https://idp.example.com/realms/tripatha \
  --set tripatha.sparql.jwt.jwksUri=https://idp.example.com/realms/tripatha/protocol/openid-connect/certs \
  --set tripatha.sparql.jwt.audience=tripatha-sparql \
  --set 'tripatha.sparql.jwt.readOnlyRoles={viewer}' \
  --set 'tripatha.sparql.jwt.adminRoles={ops-admin}' \
  --set tripatha.sparql.auditLog=true
```

---

## 5. Full-Text Search, GeoSPARQL, Inference & RDF 1.2

### 5.1 Full-Text Search (`text:matches`)
Enable with `--tripatha.text-index=true` (and optionally restrict indexed predicates via `--tripatha.text-index-predicates=...`). Supports single terms, exact phrases `"..."`, prefix wildcards `arch*`, and boolean `AND` / `OR` / `NOT` with parentheses:

```sparql
PREFIX text: <urn:tripatha:text#>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
SELECT ?s ?label WHERE {
  ?s rdfs:label ?label .
  FILTER(text:matches(?label, "\"flavian amphitheatre\" AND NOT ruin"))
}
```

### 5.2 GeoSPARQL (`geof:`)
Enable with `--tripatha.geo-index=true`. Supports `geof:distance` (with `uom:metre` / `uom:kilometre`), `geof:sfIntersects`, `geof:sfWithin`, `geof:sfContains`, `geof:sfDisjoint`, `geof:sfTouches`, `geof:sfCrosses`, `geof:sfOverlaps`, and `geof:sfEquals` over `geo:wktLiteral` geometries:

```sparql
PREFIX geo:  <http://www.opengis.net/ont/geosparql#>
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
PREFIX uom:  <http://www.opengis.net/def/uom/OGC/1.0/>
SELECT ?s ?wkt WHERE {
  ?s geo:hasGeometry/geo:asWKT ?wkt .
  FILTER(geof:distance(?wkt, "POINT(12.4922 41.8902)"^^geo:wktLiteral, uom:metre) < 2000)
}
```

### 5.3 RDFS / OWL Inference
Enable with `--tripatha.inference=true` (refreshes cached TBox ontology every `--tripatha.inference-refresh=5m`). Supports `rdfs:subClassOf`, `rdfs:subPropertyOf`, `owl:equivalentClass`, `owl:equivalentProperty`, `owl:inverseOf`, `owl:SymmetricProperty`, `owl:TransitiveProperty`, `owl:someValuesFrom`, `owl:hasValue`, `owl:intersectionOf`, `owl:oneOf`, `owl:propertyChainAxiom`, and `rdfs:domain`/`rdfs:range`.

### 5.4 RDF 1.2 / SPARQL 1.2
Enabled out of the box on all backends:
- Reified triple terms `<<( ?s ?p ?o )>>` and annotation syntax `<s> <p> <o> {| <ap> <ao> |}`
- SPARQL 1.2 built-ins: `TRIPLE`, `SUBJECT`, `PREDICATE`, `OBJECT`, `isTRIPLE`, `LANGDIR`, `hasLANGDIR`, `STRLANGDIR`
- Directional language-tagged strings (`"مرحبا"@ar--rtl`, serialized with `"its:dir"` in SPARQL JSON results)

---

## 6. Federated Queries (`SERVICE` / `SERVICE SILENT`)

Disabled by default (`--tripatha.sparql.allow-federation=false`). To enable:

```bash
./tripatha -Xms2g -Xmx2g \
  --tripatha.backend=rocksdb --tripatha.rocksdb.path=./store \
  --tripatha.sparql.allow-federation=true \
  --tripatha.sparql.federation-allowed-hosts=query.wikidata.org,*.dbpedia.org
```

Security guardrails:
- Non-`http`/`https` schemes are always rejected.
- HTTP redirects are disabled (`Redirect.NEVER`) to prevent redirect-based SSRF.
- When `federation-allowed-hosts` is empty, all loopback (`127.0.0.0/8`, `::1`), RFC-1918 private, link-local / cloud metadata (`169.254.169.254`, `fe80::/10`), CGNAT (`100.64.0.0/10`), ULA (`fc00::/7`), and multicast targets are blocked after DNS resolution.
- `SERVICE SILENT` preserves outer query solutions if a remote endpoint is blocked, unreachable, or returns an error.

---

## 7. Production Operations: Audit Logging, Backups, Compaction & Metrics

### 7.1 Structured JSON Audit Logging
Enable with `--tripatha.sparql.audit-log=true`. Emits one single-line JSON record per completed query, update, ingest, Graph Store operation, SHACL validation, backup, or compaction under SLF4J/Logback logger `org.tripatha.sparql.audit`:

```json
{"ts":"2026-12-20T11:56:04.816614Z","principal":"acme","op":"query","method":"POST","path":"/sparql","remote":"10.0.4.12","auths":["PUBLIC","ACME"],"status":"ok","cache":"MISS","elapsedMs":4,"detail":"SELECT ?s ?t WHERE { ?s <urn:title> ?t }"}
```

Route `org.tripatha.sparql.audit` to a dedicated file or SIEM appender in Logback while keeping secrets strictly absent from logs.

### 7.2 Online Hot Backups (RocksDB)
Configure `--tripatha.sparql.backup-dir=/data/backups` and `--tripatha.sparql.backup-retain=7`:
- `POST /admin/backup?name=nightly-20261220` creates a zero-downtime hard-linked RocksDB `Checkpoint` and prunes snapshots beyond `backup-retain`.
- `GET /admin/backups` lists existing snapshots with creation timestamps and sizes.
- On Kubernetes, enable `backupCronJob.enabled=true` in Helm to run scheduled backups automatically.

### 7.3 On-Demand Table Compaction (`POST /admin/compact`)
After large bulk deletes or sustained ingest bursts, trigger compaction across all tables (`spo`, `po`, `osp`, `eval`, `graphs`, `ns`, and active `text`/`textcount`/`geo`/`entity` indexes) on RocksDB, Accumulo, or HBase:

```bash
curl -X POST "http://localhost:8080/admin/compact?wait=true" \
  -H "Authorization: Bearer $OPS_API_KEY"
# {"tables":["tripatha_spo","tripatha_po","tripatha_osp","tripatha_eval","tripatha_graphs","tripatha_ns","tripatha_entity"],"wait":true,"elapsedMs":184}
```

Pass `?wait=false` to trigger asynchronous compaction and return immediately.

### 7.4 Guardrails & Prometheus Monitoring
- `--tripatha.sparql.max-concurrent-queries=64`: caps concurrent executing queries (excess calls receive `503 Service Unavailable`).
- `--tripatha.sparql.slow-query-threshold=5s`: logs slow queries and increments `tripatha_slow_queries_total`.
- `--tripatha.sparql.result-cache-mb=128`: bounded LRU cache invalidated automatically on every write, reporting `X-Tripatha-Cache: HIT|MISS` and `tripatha_result_cache_hits_total` / `misses_total`.
- Scrape `/metrics` with Prometheus (see [deploy/monitoring/grafana/dashboards/tripatha.json](../deploy/monitoring/grafana/dashboards/tripatha.json) and Helm `serviceMonitor.enabled=true`).

### 7.5 Transactions, Crash Recovery & Optimistic Concurrency (`tripatha.tx.*`)
Because Accumulo and HBase provide single-row atomicity rather than distributed multi-table transactions, Tripatha provides an opt-in, backend-agnostic transactional layer (**Levels 1–3** across Accumulo, HBase, and RocksDB, plus **Level 4a native Snapshot Isolation** on RocksDB) with **zero read-path overhead**:

```yaml
tripatha:
  tx:
    enabled: true            # enables buffered rollback, read-your-own-writes, txlog journal, and OCC
    journal: true            # Level 2: durable <prefix>txlog WAL + automatic crash recovery
    locking: graph           # Level 3: none | graph (default) | subject
    max-buffer: 100000       # fail fast if a single tx buffers more than 100k operations
    lock-lease: 30s          # TTL after which a crashed writer's lock/journal entry is recovered
    max-subject-locks: 1000  # cap on distinct subject locks in subject locking mode
    conflict-retries: 3      # automatic jittered retries on SPARQL Update / GSP conflicts before HTTP 409
    recovery-interval: 60s   # background recovery cadence for expired journal entries (0s disables)
    consistent-reads: true   # seqlock read-verify-retry on Accumulo/HBase (never return half-applied commits)
    consistent-read-retries: 5       # retries on concurrent version drift during a consistent read (0 disables retries)
    consistent-read-wait: 5s         # wait budget while an overlapping commit applies before HTTP 503 + Retry-After
    consistent-read-max-rows: 100000 # buffered row cap per consistent read before HTTP 413 (0 = unlimited)
```

- **Level 1 (Buffered `rollback()` + read-your-own-writes):** staged writes stay in memory until `commit()`. Malformed Graph Store `PUT` payloads fail with `400 Bad Request` without wiping existing graph data.
- **Level 2 (Serialized crash-safe `<prefix>txlog` journal):** every commit records a concrete `COMMITTED` batch (with its lock scopes, bump scopes, and pre-commit versions, pinned to the exact commit-lease expiry) before updating `spo`/`po`/`osp`/`graphs`/secondary indexes, and clears its slot after flush. Active writers automatically renew both lock and journal leases in the background (`lock-lease / 3`) while applying large commits, and check lease ownership (`TxLeaseFence`) before every flush, delete batch, or graph drop so a stalled/partitioned writer whose lock expired aborts cleanly without overwriting a later commit. Crashed writers are repaired oldest-first under exclusive recovery locks — both on-demand **before any later writer can take over an expired lock or commit to an overlapping scope**, and automatically on startup / every `recovery-interval` — advancing optimistic versions so delayed replay can never overwrite a later commit and without double-counting `eval` stats. With `journal: false`, crashed commits cannot be recovered and may remain visible half-applied.
- **Level 3 (Visibility-scoped Optimistic Concurrency Control):** backed by native `Store.compareAndSet` (`ConditionalWriter` on Accumulo, `checkAndMutate` on HBase, synchronized CAS on RocksDB). Use `locking: graph` for named-graph / Graph Store Protocol isolation, or `locking: subject` for concurrent entity updates in the default graph. Tenants with disjoint cell visibility labels never conflict.
  - **`409 Conflict` (`TxConflictException` / `SailConflictException`):** conflict detected *before* journaling or writing (or version drift across queries in a multi-query read-only transaction) — nothing was written, so the endpoint retries writes automatically up to `conflict-retries` and clients may safely retry.
  - **`503 Service Unavailable` (`TxReadBusyException`, with `Retry-After` header):** a consistent read on Accumulo/HBase waited for `consistent-read-wait` while an overlapping commit remained active; clients can retry after the `Retry-After` interval.
  - **`503 Service Unavailable` (`TxOutcomeUnknownException`):** a failure or lease loss occurred *after* the commit was durably journaled or writes began (for example, a server pause or network partition exceeding `lock-lease`). Tripatha **never** retries this automatically so non-idempotent updates (such as counter increments) cannot run twice; **clients must inspect the store to verify whether the update was already applied (or recovered) before sending it again**.
  - **`413 Content Too Large` (`TxConsistentReadLimitException`):** a consistent read exceeded `consistent-read-max-rows`; add a `LIMIT`, raise `consistent-read-max-rows`, or disable `consistent-reads` for unbounded streaming exports (`hasStatement` / `HEAD /sparql/data` stops at the first match and is never subject to the row cap).
- **Level 4a (Native RocksDB Snapshot Isolation & Cluster Seqlock Consistent Reads):** on standalone RocksDB, opening a transaction automatically pins a native RocksDB `Snapshot` (`IsolationLevels.SNAPSHOT`) and commits multi-table `DELETE`/`INSERT` mutations in one atomic `WriteBatch`, isolating readers from concurrent commits until `commit()`/`rollback()` with zero metadata-scan overhead. A query outside a transaction reads one snapshot from start to end. A commit larger than 256 MB, such as the drop of a graph of millions of triples, is stored in several steps that readers don't see; only if it fails or the server crashes halfway can a part of it be visible, until recovery replays it. On distributed Accumulo and HBase, `consistent-reads: true` (default) wraps reads (`SELECT`/`CONSTRUCT`/`ASK`/`DESCRIBE`, `getStatements`, `hasStatement`, `size`, `getContextIDs`, and Graph Store `GET`/`HEAD`) in two batched `<prefix>txlog` RPCs (pre-read and post-read) over `act:` / `lock:` / `tx:` / `ver:`, re-verifying all previously pinned scopes across multi-graph read-only transactions (including on read-only `commit()`), keeping unrelated named-graph reads non-blocking, and waiting up to `consistent-read-wait` while an overlapping commit writes (not while it only prepares). All servers of a store must use the same `journal` setting. Replacing or clearing a named graph of up to 20,000 triples makes readers wait only for the write itself; clearing a larger one, the default graph or everything makes them wait while whole tables are read.
- **Admin endpoints** (gated by `admin` role / API key):
  - `GET /admin/tx/status` — inspect active transaction settings, snapshot support, and any pending/expired journal entries.
  - `POST /admin/tx/recover?expiredOnly=true` — trigger immediate crash recovery of surviving `<prefix>txlog` entries.
- **Bulk ingest:** `tripatha.loader`, `tripatha.spark`, streaming `POST /sparql/data`, and large `PUT /sparql/data` payloads reaching `tx.max-buffer` (`100,000` triples by default) bypass the transaction buffer for maximum throughput, so concurrent readers may observe those bulk writes while they are in progress.
- **Accumulo scan consistency & upgrades:** `tripatha.tx.enabled=true` requires `tripatha.accumulo.scan-consistency=immediate` (combining transactions with `eventual` scan servers is rejected at startup). Do not run `<= 1.2.5` and `1.2.6+` servers simultaneously against the same transactional store (stop all servers before upgrading so the bounded `act:` and `tx:s:` slots are not mixed with older lock/journal formats).

---

## 8. Bulk Loading at Scale (`tripatha.loader` & `tripatha.spark`)

- **Standalone offline SST bulk load (`./tripatha bulk-load`)**: Loads `.nt`, `.nq`, `.nt.gz`, or `.nq.gz` files directly into a local RocksDB store via parallel range-partitioned SST generation (`O56`, ~800k triples/s on NVMe, zero WAL/compaction write amplification), auto-scaling partition buckets up to `512` for 100M–500M+ triple datasets:

  ```bash
  ./tripatha -Xms4g -Xmx4g bulk-load \
    --file /data/dataset.nt.gz \
    --rocksdb-path /data/tripatha \
    --entity-index \
    --temp-dir /fast-nvme/tmp
  ```

  Then start the server against the same directory (raising the off-heap RocksDB block cache for large stores):

  ```bash
  ./tripatha -Xms4g -Xmx4g \
    --tripatha.backend=rocksdb \
    --tripatha.rocksdb.path=/data/tripatha \
    --tripatha.rocksdb.block-cache-mb=4096 \
    --tripatha.entity-index=true
  ```

- **HTTP streaming ingest (`POST /sparql/data`)**: Best up to tens of millions of triples into a live endpoint (supports gzip N-Triples/Turtle/N-Quads/TriG/RDF-XML/JSON-LD, ~50k-triple batches).
- **Single-host offline bulk build (`tripatha.loader/run.sh build`)**: Sorts statements into native RocksDB SST files, Accumulo RFiles, or HBase HFiles and imports them directly without write amplification. See [tripatha.loader/README.md](../tripatha.loader/README.md).
- **Distributed Spark 4.2 bulk build (`tripatha.spark`)**: Generates and imports Accumulo RFiles or HBase HFiles across a Spark cluster (tested to 1B triples on Accumulo and 100M labeled triples on HBase). See [tripatha.spark/README.md](../tripatha.spark/README.md).
- **Resumable index rebuild (`tripatha.loader/run.sh rebuild`)**: Adds full-text, GeoSPARQL, or entity indexes to an existing store offline or while serving reads, with delete-log replay (`RebuildLog`) on finish.

### 8.1 Distributed Spark SQL Analytics & Writes (`format("tripatha")`, O12 / O12b)

`tripatha.spark-<version>-job.jar` registers a bidirectional **Spark 4.2 DataSource V2** provider (`shortName = "tripatha"`) that reads HBase, Accumulo, or RocksDB tables directly in parallel across region/tablet split boundaries with predicate pushdown (`subject`, `predicate`, `object`+`datatype`, `graph`), column projection pruning, and native cell-level visibility enforcement — and writes (or deletes) derived RDF 1.1/1.2 quads + visibility labels directly back into Tripatha:

```python
df = (spark.read.format("tripatha")
      .option("backend", "hbase")                         # or "accumulo" / "rocksdb"
      .option("tablePrefix", "tripatha_")
      .option("auths", "PUBLIC,TENANT_A")                 # enforced natively by HBase/Accumulo/RocksDB
      .option("hbase.site", "/etc/hbase/hbase-site.xml")
      .option("hbase.user", "tripatha")
      .load())

df.createOrReplaceTempView("triples")
spark.sql("""
  SELECT predicate, COUNT(*) AS cnt
  FROM triples
  GROUP BY predicate
  ORDER BY cnt DESC
  LIMIT 10
""").show()

# Write derived quads back (accepts 3-to-7 string columns: subject, predicate, object, [datatype, language, graph, visibility])
(derived_df.write.format("tripatha")
      .mode("append")
      .option("backend", "hbase")
      .option("tablePrefix", "tripatha_")
      .option("defaultGraph", "urn:graph:spark-analytics")
      .option("defaultVisibility", "PUBLIC")
      .option("hbase.site", "/etc/hbase/hbase-site.xml")
      .option("hbase.user", "tripatha")
      .save())
```

Read schema: `(subject STRING, predicate STRING, object STRING, datatype STRING, language STRING, graph STRING, visibility STRING)`. Pushing `WHERE predicate = '...'` automatically switches from `spo` to `po` and prunes non-overlapping regions/tablets. Pass `.option("writeMode", "delete")` with `.option("auths", ...)` to delete matching quads. See [`examples/python/pyspark_graph_analytics.py`](../examples/python/pyspark_graph_analytics.py) for a complete runnable job.

---

## 9. Tuning & Troubleshooting

- **GraalVM Native Image heap:** Always set `-Xms` equal to `-Xmx` (e.g., `-Xms4g -Xmx4g`). Leaving `-Xms` low causes frequent Serial GC minor collections under heavy BI aggregations.
- **RocksDB block cache (`--tripatha.rocksdb.block-cache-mb`):** Defaults to 32–256 MiB (auto-scaled from max heap). For 100M–500M triple single-node stores, raise this (e.g. `2048`–`8192` MiB off-heap native memory) to keep hot 4 KB blocks uncompressed without increasing Serial GC heap size.
- **Entity index (`--tripatha.entity-index=true`):** Strongly recommended for star-shaped analytical and multi-attribute queries (`?s a :Product ; :p1 <c1> ; :p2 <c2>`).
- **Inspecting slow queries:** Use `POST /sparql/explain` to check chosen join operators (`RyaEntityPrefetch`, `RyaBatchedJoin`, `SubjectMergeJoin`, `EagerPartialGroup`, `BatchedExistsFilter`) and statistics cardinality estimates without scanning storage, or open the **Trace** panel in YASGUI to stream exact storage ranges and cell counts live.
- **Visibility debugging:** If a query unexpectedly returns zero rows, verify (1) the caller's API key `authorizations` includes all labels in the stored visibility expressions, and (2) on HBase/Accumulo, the underlying storage user was granted those labels (`tripatha.loader/run.sh labels`).
