#!/usr/bin/env bash
#
# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Runnable HTTP recipes for a Tripatha SPARQL endpoint.
# Usage:
#   examples/http-recipes.sh [ENDPOINT_BASE_URL] [API_KEY]
set -euo pipefail

BASE="${1:-http://localhost:8080}"
KEY="${2:-}"
AUTH_ARGS=()
if [ -n "$KEY" ]; then
  AUTH_ARGS=(-H "X-API-Key: $KEY")
fi

echo "== 1. Health & Readiness =="
curl -sf "$BASE/health" && echo
curl -sf "$BASE/ready" && echo

echo "== 2. SPARQL 1.2 Annotated INSERT DATA =="
curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/sparql" \
  -H 'Content-Type: application/sparql-update' \
  --data-binary '
PREFIX ex:   <http://example.org/>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
INSERT DATA {
  ex:alice a ex:Person ;
    rdfs:label "Alice"@en--ltr ;
    ex:worksFor ex:acme {| ex:since 2022 ; ex:confidence 0.98 |} .
}'
echo "Inserted."

echo "== 3. SPARQL 1.2 Annotation Query =="
curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/sparql" \
  -H 'Content-Type: application/sparql-query' \
  -H 'Accept: application/sparql-results+json' \
  --data-binary '
PREFIX ex: <http://example.org/>
SELECT ?person ?org ?since ?conf WHERE {
  ?person ex:worksFor ?org {| ex:since ?since ; ex:confidence ?conf |} .
}' && echo

echo "== 4. Streaming Bulk Ingest (N-Triples) =="
printf '<http://example.org/bob> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Person> .\n' | \
  curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/sparql/data" \
    -H 'Content-Type: application/n-triples' --data-binary @-

echo "== 5. W3C Graph Store Protocol (PUT + GET; atomic when --tripatha.tx.enabled=true) =="
curl -sf "${AUTH_ARGS[@]}" -X PUT "$BASE/sparql/graph-store?graph=urn:demo:g1" \
  -H 'Content-Type: text/turtle' \
  --data-binary '@prefix ex: <http://example.org/> . ex:g1node ex:tag "hello" .'
curl -sf "${AUTH_ARGS[@]}" -H 'Accept: text/turtle' "$BASE/sparql/graph-store?graph=urn:demo:g1" && echo

echo "== 6. W3C SHACL Validation =="
curl -sf "${AUTH_ARGS[@]}" -i -X POST "$BASE/sparql/validate?default" \
  -H 'Content-Type: text/turtle' \
  -H 'Accept: text/turtle' \
  --data-binary '
@prefix sh: <http://www.w3.org/ns/shacl#> .
@prefix ex: <http://example.org/> .
ex:PersonShape a sh:NodeShape ;
  sh:targetClass ex:Person ;
  sh:property [ sh:path ex:worksFor ; sh:minCount 1 ] .' | head -n 20

echo "== 7. Query Plan EXPLAIN =="
curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/sparql/explain" \
  -H 'Content-Type: application/sparql-query' \
  --data-binary 'SELECT ?s ?o WHERE { ?s <http://example.org/worksFor> ?o }' && echo

echo "== 8. On-Demand Table Compaction (admin key required if multi-tenant) =="
curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/admin/compact?wait=true" || echo "(skipped: requires allow-admin)"

echo "== 9. Transaction Journal Status & Crash Recovery (v1.2+) =="
curl -sf "${AUTH_ARGS[@]}" "$BASE/admin/tx/status" || echo "(skipped: requires allow-admin)"
curl -sf "${AUTH_ARGS[@]}" -X POST "$BASE/admin/tx/recover?expiredOnly=true" || echo "(skipped: requires allow-admin)"
