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
# Compares Tripatha (RocksDB native) with Oxigraph 0.5.14 on a 3.9M-statement RDF 1.2 / SPARQL 1.2
# benchmark (triple terms <<( s p o )>>, rdf:reifies, SUBJECT/OBJECT/isTRIPLE, hasLANGDIR/LANGDIR).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
ENTITIES="${1:-150000}"
DIR="$HERE/target/compare/rdf12-$ENTITIES"
NATIVE="$ROOT/tripatha.standalone/target/tripatha"
OXI="$HOME/.m2/repository/.cache/tripatha-compare/oxigraph_v0.5.14_aarch64_apple"
BENCH_CP="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

mkdir -p "$DIR" "$HERE/target/compare/logs"

if [ ! -f "$DIR/ready" ]; then
  echo "Generating RDF 1.2 dataset ($ENTITIES entities)..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.Rdf12Gen "$DIR" "$ENTITIES" 5
  shasum -a 256 "$DIR/data.nt.gz" | awk '{ print $1 }' > "$DIR/data.sha256"
  date -u +%Y-%m-%d > "$DIR/generated"
  touch "$DIR/ready"
fi

if [ ! -f "$DIR/tripatha-load-seconds" ]; then
  echo "Loading Tripatha RDF 1.2 store..." >&2
  t0=$(date +%s)
  "$JAVA_BIN" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED -Xmx6g \
    -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$BENCH_CP" org.tripatha.loader.bench.RdfFileLoad \
    --rocksdb-path "$DIR/tripatha" --file "$DIR/data.nt.gz" --id "$(cat "$DIR/data.sha256")" --table-prefix rdf12_ > "$DIR/tripatha-load.log" 2>&1
  echo $(( $(date +%s) - t0 )) > "$DIR/tripatha-load-seconds"
fi

if [ ! -f "$DIR/oxigraph/ready" ]; then
  echo "Loading Oxigraph RDF 1.2 store..." >&2
  rm -rf "$DIR/oxigraph" && mkdir -p "$DIR/oxigraph"
  t0=$(date +%s)
  gzip -dc "$DIR/data.nt.gz" | "$OXI" load --location "$DIR/oxigraph/store" --format nt > "$DIR/oxigraph/load.log" 2>&1
  "$OXI" optimize --location "$DIR/oxigraph/store" >> "$DIR/oxigraph/load.log" 2>&1
  echo $(( $(date +%s) - t0 )) > "$DIR/oxigraph/load-seconds"
  touch "$DIR/oxigraph/ready"
fi

CLONE="$HERE/target/compare/tripatha-rdf12-store"
pid=""
rss_mb=""
cleanup() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$CLONE"
}
trap cleanup EXIT

wait_ready() {
  local i
  for i in $(seq 1 120); do
    if curl -sf -o /dev/null -X POST -H 'Content-Type: application/sparql-query' -H 'Accept: text/tab-separated-values' \
        --data-binary 'SELECT ?x WHERE { BIND(1 AS ?x) }' "$2"; then
      return 0
    fi
    sleep 1
  done
  echo "$1 failed to start" >&2
  exit 1
}

stop() {
  local kb
  kb="$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ' || echo 0)"
  rss_mb="$(LC_ALL=C awk -v kb="${kb:-0}" 'BEGIN { printf "%.0f MB", kb / 1024 }')"
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  pid=""
}

RESULTS="$DIR/runs/$(date +%Y%m%d-%H%M%S)"
OUT="$DIR/reports"
mkdir -p "$RESULTS" "$OUT"

rm -rf "$CLONE"
if [ "$(uname -s)" = Darwin ]; then cp -cR "$DIR/tripatha" "$CLONE"; else cp -R --reflink=auto "$DIR/tripatha" "$CLONE"; fi
"$NATIVE" -Xmx6g -Xms6g --server.address=127.0.0.1 --server.port=7131 --logging.level.root=warn \
  --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$CLONE" --tripatha.table-prefix=rdf12_ \
  --tripatha.entity-index=true --tripatha.sparql.query-timeout=60s > "$HERE/target/compare/logs/rdf12-tripatha.log" 2>&1 &
pid=$!
wait_ready tripatha "http://127.0.0.1:7131/sparql"
echo "Measuring tripatha on RDF 1.2..." >&2
"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
  --endpoint "tripatha=http://127.0.0.1:7131/sparql" --warmup 3 --runs 10 --timeout 60 \
  --raw "$RESULTS/tripatha.tsv" > "$HERE/target/compare/logs/rdf12-measure-tripatha.log" 2>&1
stop
t_rss="$rss_mb"
rm -rf "$CLONE"

"$OXI" serve-read-only --location "$DIR/oxigraph/store" --bind 127.0.0.1:7133 --union-default-graph \
  --timeout-s 60 > "$HERE/target/compare/logs/rdf12-oxigraph.log" 2>&1 &
pid=$!
wait_ready oxigraph "http://127.0.0.1:7133/query"
echo "Measuring oxigraph on RDF 1.2..." >&2
"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
  --endpoint "oxigraph=http://127.0.0.1:7133/query" --warmup 3 --runs 10 --timeout 60 \
  --raw "$RESULTS/oxigraph.tsv" > "$HERE/target/compare/logs/rdf12-measure-oxigraph.log" 2>&1
stop
o_rss="$rss_mb"

t_gb="$(du -sk "$DIR/tripatha" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
o_gb="$(du -sk "$DIR/oxigraph/store" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench \
  --result "$RESULTS/tripatha.tsv" --result "$RESULTS/oxigraph.tsv" \
  --info "RDF 1.2 / SPARQL 1.2 provenance benchmark: $(cat "$DIR/statements") statements ($ENTITIES entities, 900k reified triple terms <<( s p o )>>, directional language strings), 8 templates × 5 instances." \
  --info "Tripatha (RocksDB native, PGO): loaded in $(cat "$DIR/tripatha-load-seconds") s ($t_gb on disk), RSS $t_rss." \
  --info "Oxigraph 0.5.14: loaded and optimized in $(cat "$DIR/oxigraph/load-seconds") s ($o_gb on disk), RSS $o_rss." \
  --out "$OUT"
