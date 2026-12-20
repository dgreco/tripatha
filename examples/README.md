# Tripatha Quickstart Examples

Self-contained examples covering Tripatha's core developer workflows:

| Example | Description |
|---|---|
| [embedded-rocksdb/](embedded-rocksdb/) | Minimal Java 25 Maven app embedding Tripatha directly on RocksDB (RDF 1.2, cell-level visibility, full-text & GeoSPARQL indexes — no HTTP server required). |
| [multi-tenant-apikeys.yaml](multi-tenant-apikeys.yaml) | Production-ready Spring Boot multi-tenant API keys configuration (`acme`, `globex`, `analyst-ro`, `platform-ops`) with cell-level visibility isolation and audit logging. |
| [http-recipes.sh](http-recipes.sh) | Runnable `curl` recipes for SPARQL 1.1/1.2 queries & annotations, bulk streaming ingest, W3C Graph Store Protocol, W3C SHACL validation, `EXPLAIN`, `SERVICE` federation, multi-tenant API keys, online backups, and `POST /admin/compact`. |

For complete installation, architecture, and operational guides, see:
- [User Manual](../docs/USER_MANUAL.md)
- [Architecture & Storage Design](../docs/ARCH.md)
- [Helm Chart](../deploy/helm/tripatha/values.yaml)
