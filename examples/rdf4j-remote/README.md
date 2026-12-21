# Remote RDF4J 6.1 Client for Standalone Tripatha

This standalone Maven project connects remotely over HTTP to a running single-instance Tripatha server using standard **RDF4J 6.1 `SPARQLRepository`** — no Tripatha JARs are required on the client classpath.

## 1. Start a single-instance Tripatha server

Using the native executable (or Docker image `ghcr.io/dgreco/tripatha:latest`):

```bash
# Native executable (RocksDB, with full-text, GeoSPARQL, and v1.2 ACID transactions enabled)
./tripatha -Xms1g -Xmx1g \
  --tripatha.backend=rocksdb \
  --tripatha.rocksdb.path=/tmp/tripatha-demo \
  --tripatha.text-index=true \
  --tripatha.geo-index=true \
  --tripatha.tx.enabled=true \
  --tripatha.tx.locking=graph

# Or with Docker:
docker run --rm -p 8080:8080 -v tripatha-demo:/data ghcr.io/dgreco/tripatha:latest \
  --tripatha.text-index=true --tripatha.geo-index=true --tripatha.tx.enabled=true
```

## 2. Run the remote RDF4J client

```bash
mvn -f examples/rdf4j-remote/pom.xml compile exec:java
```

### Options & Environment Variables

| Variable / Flag | Default | Description |
|---|---|---|
| `TRIPATHA_URL` / `--url URL` | `http://localhost:8080/sparql` | Remote Tripatha SPARQL endpoint URL |
| `TRIPATHA_API_KEY` | *(unset)* | Optional Bearer API key or OIDC/JWT token (`Authorization: Bearer ...`) |
| `TRIPATHA_AUTHS` | *(unset)* | Optional comma-separated visibility labels narrowing read authorizations |
| `--keep` | *(cleanup enabled)* | Keep the `<urn:example:rdf4j-remote>` graph after the run instead of dropping it |
