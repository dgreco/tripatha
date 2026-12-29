# Tripatha Examples

Runnable examples for embedding Tripatha, querying it from Python/TypeScript/curl, storing RDF 1.2 GraphRAG provenance, and deploying multi-tenant authentication.

| Example | Path | Description |
|---|---|---|
| **Java + Keycloak label authorization** | [`keycloak-labels/`](keycloak-labels/) | Start Keycloak, Tripatha and a Java 25 client with Docker Compose. Four service accounts query the same project and verify which facts they can read or write. |
| **Remote Java 25 + RDF4J Client** | [`rdf4j-remote/`](rdf4j-remote/) | Pure RDF4J 6.1 `SPARQLRepository` remote HTTP client against standalone Tripatha (SPARQL 1.2 updates/queries, RDF 1.2 provenance, `text:matches`, `geof:distance`, `stats:approxInstances`, Bearer auth). |
| **Embedded Java 25 + RocksDB** | [`embedded-rocksdb/`](embedded-rocksdb/) | Zero-server embedded RDF 1.2 triple store via `RocksStore` + `RyaSailFactory`, demonstrating cell-level visibility, **Level 1 buffered `rollback()` & RYW**, **Level 3 OCC (`SailConflictException`)**, and **Level 4a native RocksDB Snapshot Isolation**. |
| **PySpark Graph Analytics (O12)** | [`python/pyspark_graph_analytics.py`](python/pyspark_graph_analytics.py) | Bidirectional Spark 4.2 DataSource V2 (`format("tripatha")`) reading visible quads, computing out-degree analytics, and writing derived quads back with visibility labels. |
| **Python Quickstart** | [`python/tripatha_quickstart.py`](python/tripatha_quickstart.py) | Zero-dependency Python 3 SPARQL 1.1/1.2 client with bulk ingest, Bearer API-key/JWT auth, and visibility labels. |
| **GraphRAG RDF 1.2 Provenance** | [`python/graphrag_provenance.py`](python/graphrag_provenance.py) | Stores LLM-extracted facts with RDF 1.2 reifier annotations (`{\| ... \|}`) and runs confidence-filtered provenance retrieval. |
| **TypeScript Quickstart** | [`typescript/quickstart.ts`](typescript/quickstart.ts) | Node 22+ native `fetch` typed SPARQL 1.2 client with directional language tags (`its:dir`) and cache status headers. |
| **Hardened Tag Permissions (ABAC + JWT)** | [`secure-tag-permissions/`](secure-tag-permissions/) | Complete runnable defense-in-depth example using asymmetric `RS256` OIDC/JWT + JWKS, boolean cell-level visibility (`A&B`, `(A\|B)&C`), write auto-tagging, anti-forgery, full-text & cache isolation, and 19 automated security assertions. |
| **Multi-Tenant API Keys, OIDC/JWT & ACIDity** | [`multi-tenant-apikeys.yaml`](multi-tenant-apikeys.yaml) | Ready-to-mount Spring Boot YAML configuring named per-tenant API keys (`tripatha.sparql.api-keys.*`), OIDC/JWT (`tripatha.sparql.jwt.*`), visibility-scoped **`tripatha.tx.*` ACID transactions**, and JSON audit logging. |
| **HTTP API Recipes** | [`http-recipes.sh`](http-recipes.sh) | Copy-paste `curl` recipes for SPARQL 1.1/1.2, atomic Graph Store Protocol `PUT`, streaming gzip ingest, SHACL validation, explain, compaction, and **`/admin/tx/status` + `/admin/tx/recover`**. |
