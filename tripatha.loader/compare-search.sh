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
# Benchmarks Tripatha's native full-text (text:matches) and GeoSPARQL (geof:distance /
# geof:sfIntersects) secondary indexes against unindexed scan+filter evaluation on a
# 1.2M-statement dataset with cell-level visibility labels (PUBLIC / INTERNAL), verifying
# exact result parity across all 8 query templates (T01..T05, G01..G02, H01).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
PLACES="${1:-150000}"
PER_TEMPLATE="${2:-5}"
AUTHS="${3:-PUBLIC,INTERNAL}"
DIR="$HERE/target/compare/search-$PLACES"
NATIVE="$ROOT/tripatha.standalone/target/tripatha"
BENCH_CP="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

mkdir -p "$DIR" "$HERE/target/compare/logs"

echo "Preparing Search/Geo dataset ($PLACES places, ~$((PLACES * 8)) statements)..." >&2
"$JAVA_BIN" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED -Xmx4g \
  -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$BENCH_CP" org.tripatha.loader.bench.SearchGeoGen \
  "$DIR" "$PLACES" "$PER_TEMPLATE"

CLONE="$HERE/target/compare/tripatha-search-store"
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

run_mode() {
  local label="$1" text_idx="$2" geo_idx="$3" port="$4" out_tsv="$5"
  rm -rf "$CLONE"
  if [ "$(uname -s)" = Darwin ]; then cp -cR "$DIR/tripatha" "$CLONE"; else cp -R --reflink=auto "$DIR/tripatha" "$CLONE"; fi
  if [ "$text_idx" = false ] && [ "$geo_idx" = false ]; then
    "$JAVA_BIN" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED -Xmx1g \
      -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$BENCH_CP" org.tripatha.loader.bench.SearchGeoGen \
      --drop-search-indexes "$CLONE" search_
  fi
  "$NATIVE" -Xmx4g -Xms4g --server.address=127.0.0.1 "--server.port=$port" --logging.level.root=warn \
    --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$CLONE" --tripatha.table-prefix=search_ \
    --tripatha.entity-index=true "--tripatha.text-index=$text_idx" "--tripatha.geo-index=$geo_idx" \
    "--tripatha.sparql.authorizations=$AUTHS" --tripatha.sparql.query-timeout=30s \
    > "$HERE/target/compare/logs/search-$label.log" 2>&1 &
  pid=$!
  wait_ready "$label" "http://127.0.0.1:$port/sparql"
  echo "Measuring $label (text=$text_idx geo=$geo_idx auths=$AUTHS)..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
    --endpoint "$label=http://127.0.0.1:$port/sparql" --warmup 2 --runs 5 --timeout 30 \
    --raw "$out_tsv" > "$HERE/target/compare/logs/search-measure-$label.log" 2>&1
  stop
  rm -rf "$CLONE"
}

RESULTS="$DIR/runs/$(date +%Y%m%d-%H%M%S)"
OUT="$DIR/reports"
mkdir -p "$RESULTS" "$OUT"

run_mode indexed true true 7141 "$RESULTS/indexed.tsv"
idx_rss="$rss_mb"

run_mode unindexed false false 7142 "$RESULTS/unindexed.tsv"
unidx_rss="$rss_mb"

t_gb="$(du -sk "$DIR/tripatha" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench \
  --result "$RESULTS/indexed.tsv" --result "$RESULTS/unindexed.tsv" \
  --info "Full-Text + GeoSPARQL benchmark: $(cat "$DIR/statements") statements ($PLACES places, text+geo+entity indexes, cell-level visibility PUBLIC/INTERNAL, auths=$AUTHS), 8 templates × $PER_TEMPLATE instances." \
  --info "Indexed (text=true, geo=true): $t_gb on disk, RSS $idx_rss. Unindexed (text=false, geo=false): RSS $unidx_rss." \
  --out "$OUT"
LATEST="$(ls -t "$OUT"/*.md | head -1)"
cat "$LATEST"
