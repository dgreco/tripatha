# Tripatha Examples

Runnable examples for embedding Tripatha, querying it from Python/TypeScript/curl, storing RDF 1.2 GraphRAG provenance, and deploying multi-tenant authentication.

| Example | Path | Description |
|---|---|---|
| **Embedded Java 25 + RocksDB** | [`embedded-rocksdb/`](embedded-rocksdb/) | Zero-server embedded RDF 1.2 triple store via `RocksStore` + `RyaSailFactory`. |
| **Python Quickstart** | [`python/tripatha_quickstart.py`](python/tripatha_quickstart.py) | Zero-dependency Python 3 SPARQL 1.1/1.2 client with bulk ingest, Bearer API-key/JWT auth, and visibility labels. |
| **GraphRAG RDF 1.2 Provenance** | [`python/graphrag_provenance.py`](python/graphrag_provenance.py) | Stores LLM-extracted facts with RDF 1.2 reifier annotations (`{\| ... \|}`) and runs confidence-filtered provenance retrieval. |
| **TypeScript Quickstart** | [`typescript/quickstart.ts`](typescript/quickstart.ts) | Node 22+ native `fetch` typed SPARQL 1.2 client with directional language tags (`its:dir`) and cache status headers. |
| **Multi-Tenant API Keys & OIDC/JWT** | [`multi-tenant-apikeys.yaml`](multi-tenant-apikeys.yaml) | Ready-to-mount Spring Boot YAML configuring named per-tenant API keys (`tripatha.sparql.api-keys.*`), OIDC/JWT (`tripatha.sparql.jwt.*`), and JSON audit logging. |
| **HTTP API Recipes** | [`http-recipes.sh`](http-recipes.sh) | Copy-paste `curl` recipes for SPARQL 1.1/1.2, Graph Store Protocol, streaming gzip ingest, SHACL validation, explain, backup, and compaction. |
