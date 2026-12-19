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
# Benchmarks Tripatha's zero-materialization query-time OWL/RDFS inference (rdfs:subClassOf,
# rdfs:subPropertyOf, owl:TransitiveProperty, owl:inverseOf, owl:SymmetricProperty) on a
# LUBM-style university ontology + dataset, comparing --tripatha.inference=true vs false.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
UNIVERSITIES="${1:-50}"
DIR="$HERE/target/compare/lubm-$UNIVERSITIES"
NATIVE="$ROOT/tripatha.standalone/target/tripatha"
BENCH_CP="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

mkdir -p "$DIR" "$HERE/target/compare/logs"

if [ ! -f "$DIR/ready" ]; then
  echo "Generating LUBM OWL/RDFS dataset ($UNIVERSITIES universities)..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.LubmGen "$DIR" "$UNIVERSITIES" 5
  shasum -a 256 "$DIR/data.nt.gz" | awk '{ print $1 }' > "$DIR/data.sha256"
  date -u +%Y-%m-%d > "$DIR/generated"
  touch "$DIR/ready"
fi

if [ ! -f "$DIR/tripatha-load-seconds" ]; then
  echo "Loading Tripatha LUBM store (zero materialization)..." >&2
  t0=$(date +%s)
  "$JAVA_BIN" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED -Xmx6g \
    -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$BENCH_CP" org.tripatha.loader.bench.RdfFileLoad \
    --rocksdb-path "$DIR/tripatha" --file "$DIR/data.nt.gz" --id "$(cat "$DIR/data.sha256")" --table-prefix lubm_ > "$DIR/tripatha-load.log" 2>&1
  echo $(( $(date +%s) - t0 )) > "$DIR/tripatha-load-seconds"
fi

CLONE="$HERE/target/compare/tripatha-lubm-store"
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

run_mode() {
  local name="$1" infer="$2" port="$3"
  rm -rf "$CLONE"
  if [ "$(uname -s)" = Darwin ]; then cp -cR "$DIR/tripatha" "$CLONE"; else cp -R --reflink=auto "$DIR/tripatha" "$CLONE"; fi
  "$NATIVE" -Xmx6g -Xms6g --server.address=127.0.0.1 "--server.port=$port" --logging.level.root=warn \
    --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$CLONE" --tripatha.table-prefix=lubm_ \
    --tripatha.entity-index=true "--tripatha.inference=$infer" --tripatha.sparql.query-timeout=60s \
    > "$HERE/target/compare/logs/lubm-$name.log" 2>&1 &
  pid=$!
  wait_ready "$name" "http://127.0.0.1:$port/sparql"
  echo "Measuring $name on LUBM OWL/RDFS..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
    --endpoint "$name=http://127.0.0.1:$port/sparql" --warmup 3 --runs 10 --timeout 60 \
    --raw "$RESULTS/$name.tsv" > "$HERE/target/compare/logs/lubm-measure-$name.log" 2>&1
  stop
  rm -rf "$CLONE"
}

run_mode "tripatha-infer" true 7141
infer_rss="$rss_mb"
run_mode "tripatha-base" false 7142
base_rss="$rss_mb"

t_gb="$(du -sk "$DIR/tripatha" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench \
  --result "$RESULTS/tripatha-infer.tsv" --result "$RESULTS/tripatha-base.tsv" \
  --info "LUBM-style OWL/RDFS inference benchmark: $(cat "$DIR/statements") statements ($UNIVERSITIES universities, zero load-time materialization), 8 templates × 5 instances." \
  --info "Tripatha (RocksDB native, PGO, --tripatha.inference=true): loaded in $(cat "$DIR/tripatha-load-seconds") s ($t_gb on disk), RSS $infer_rss." \
  --info "Baseline (--tripatha.inference=false, same store): RSS $base_rss. Row-count deltas show facts derived purely at query time." \
  --out "$OUT"
