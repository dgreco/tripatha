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
# Compares Tripatha (RocksDB native), Oxigraph 0.5.14, and Apache Jena Fuseki (TDB2) on a
# 3.9M-statement RDF 1.2 / SPARQL 1.2 benchmark (triple terms <<( s p o )>>, rdf:reifies,
# SUBJECT/OBJECT/isTRIPLE, hasLANGDIR/LANGDIR).
#
#   tripatha.loader/compare-rdf12.sh [--entities 150000] [--engines tripatha,oxigraph,fuseki] [--warmup 3] [--runs 10] [--timeout 60]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
ENTITIES="150000"
ENGINES="tripatha,oxigraph,fuseki"
WARMUP=3
RUNS=10
TIMEOUT=60
while [ $# -gt 0 ]; do
  case "$1" in
    --entities) ENTITIES="$2"; shift ;;
    --engines) ENGINES="$2"; shift ;;
    --warmup) WARMUP="$2"; shift ;;
    --runs) RUNS="$2"; shift ;;
    --timeout) TIMEOUT="$2"; shift ;;
    [0-9]*) ENTITIES="$1" ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
has() {
  case ",$ENGINES," in
    *",$1,"*) return 0 ;;
    *) return 1 ;;
  esac
}
DIR="$HERE/target/compare/rdf12-$ENTITIES"
NATIVE="$ROOT/tripatha.standalone/target/tripatha"
OXI="$HOME/.m2/repository/.cache/tripatha-compare/oxigraph_v0.5.14_aarch64_apple"
FJAR="${FUSEKI_JAR:-}"
if [ -z "$FJAR" ]; then
  for p in /opt/homebrew/opt/fuseki/libexec/fuseki-server.jar /usr/local/opt/fuseki/libexec/fuseki-server.jar; do
    if [ -f "$p" ]; then FJAR="$p"; break; fi
  done
fi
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

if has oxigraph && [ ! -f "$DIR/oxigraph/ready" ]; then
  echo "Loading Oxigraph RDF 1.2 store..." >&2
  rm -rf "$DIR/oxigraph" && mkdir -p "$DIR/oxigraph"
  t0=$(date +%s)
  gzip -dc "$DIR/data.nt.gz" | "$OXI" load --location "$DIR/oxigraph/store" --format nt > "$DIR/oxigraph/load.log" 2>&1
  "$OXI" optimize --location "$DIR/oxigraph/store" >> "$DIR/oxigraph/load.log" 2>&1
  echo $(( $(date +%s) - t0 )) > "$DIR/oxigraph/load-seconds"
  touch "$DIR/oxigraph/ready"
fi

if has fuseki && [ ! -f "$DIR/fuseki/ready" ]; then
  echo "Loading Apache Jena Fuseki RDF 1.2 store (TDB2 parallel + stats.opt)..." >&2
  rm -rf "$DIR/fuseki" && mkdir -p "$DIR/fuseki"
  t0=$(date +%s)
  "$JAVA_BIN" -Xms4g -Xmx4g -cp "$FJAR" tdb2.tdbloader --loader=parallel --loc="$DIR/fuseki/store" "$DIR/data.nt.gz" > "$DIR/fuseki/load.log" 2>&1
  if [ -d "$DIR/fuseki/store/Data-0001" ]; then
    "$JAVA_BIN" -Xms2g -Xmx2g -cp "$FJAR" tdb2.tdbstats --loc="$DIR/fuseki/store" > "$DIR/fuseki/store/Data-0001/stats.opt.tmp" 2>> "$DIR/fuseki/load.log" &&
      mv "$DIR/fuseki/store/Data-0001/stats.opt.tmp" "$DIR/fuseki/store/Data-0001/stats.opt"
  fi
  echo $(( $(date +%s) - t0 )) > "$DIR/fuseki/load-seconds"
  touch "$DIR/fuseki/ready"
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

REPORTS=()
INFO=(--info "RDF 1.2 / SPARQL 1.2 provenance benchmark: $(cat "$DIR/statements") statements ($ENTITIES entities, 900k reified triple terms <<( s p o )>>, directional language strings), 8 templates × 5 instances.")

if has tripatha; then
  rm -rf "$CLONE"
  if [ "$(uname -s)" = Darwin ]; then cp -cR "$DIR/tripatha" "$CLONE"; else cp -R --reflink=auto "$DIR/tripatha" "$CLONE"; fi
  "$NATIVE" -Xmx6g -Xms6g --server.address=127.0.0.1 --server.port=7131 --logging.level.root=warn \
    --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$CLONE" --tripatha.table-prefix=rdf12_ \
    --tripatha.entity-index=true "--tripatha.sparql.query-timeout=${TIMEOUT}s" > "$HERE/target/compare/logs/rdf12-tripatha.log" 2>&1 &
  pid=$!
  wait_ready tripatha "http://127.0.0.1:7131/sparql"
  echo "Measuring tripatha on RDF 1.2..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
    --endpoint "tripatha=http://127.0.0.1:7131/sparql" --warmup "$WARMUP" --runs "$RUNS" --timeout "$TIMEOUT" \
    --raw "$RESULTS/tripatha.tsv" > "$HERE/target/compare/logs/rdf12-measure-tripatha.log" 2>&1
  stop
  t_rss="$rss_mb"
  rm -rf "$CLONE"
  t_gb="$(du -sk "$DIR/tripatha" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
  REPORTS+=(--result "$RESULTS/tripatha.tsv")
  INFO+=(--info "Tripatha (RocksDB native, PGO): loaded in $(cat "$DIR/tripatha-load-seconds") s ($t_gb on disk), RSS $t_rss.")
fi

if has oxigraph; then
  "$OXI" serve-read-only --location "$DIR/oxigraph/store" --bind 127.0.0.1:7133 --union-default-graph \
    --timeout-s "$TIMEOUT" > "$HERE/target/compare/logs/rdf12-oxigraph.log" 2>&1 &
  pid=$!
  wait_ready oxigraph "http://127.0.0.1:7133/query"
  echo "Measuring oxigraph on RDF 1.2..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
    --endpoint "oxigraph=http://127.0.0.1:7133/query" --warmup "$WARMUP" --runs "$RUNS" --timeout "$TIMEOUT" \
    --raw "$RESULTS/oxigraph.tsv" > "$HERE/target/compare/logs/rdf12-measure-oxigraph.log" 2>&1
  stop
  o_rss="$rss_mb"
  o_gb="$(du -sk "$DIR/oxigraph/store" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
  REPORTS+=(--result "$RESULTS/oxigraph.tsv")
  INFO+=(--info "Oxigraph 0.5.14: loaded and optimized in $(cat "$DIR/oxigraph/load-seconds") s ($o_gb on disk), RSS $o_rss.")
fi

if has fuseki; then
  fver="$("$JAVA_BIN" -jar "$FJAR" --version 2>&1 | head -1 | awk '{ print $NF }')"
  FUSEKI_BASE="$DIR/fuseki/run" "$JAVA_BIN" -Xmx6g -Xms6g -jar "$FJAR" --tdb2 --loc="$DIR/fuseki/store" \
    --port 7134 --localhost "--timeout=$((TIMEOUT * 1000))" /ds > "$HERE/target/compare/logs/rdf12-fuseki.log" 2>&1 &
  pid=$!
  wait_ready fuseki "http://127.0.0.1:7134/ds/query"
  echo "Measuring fuseki on RDF 1.2..." >&2
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench --queries "$DIR/queries" \
    --endpoint "fuseki=http://127.0.0.1:7134/ds/query" --warmup "$WARMUP" --runs "$RUNS" --timeout "$TIMEOUT" \
    --raw "$RESULTS/fuseki.tsv" > "$HERE/target/compare/logs/rdf12-measure-fuseki.log" 2>&1
  stop
  f_rss="$rss_mb"
  f_gb="$(du -sk "$DIR/fuseki/store" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }')"
  REPORTS+=(--result "$RESULTS/fuseki.tsv")
  INFO+=(--info "Apache Jena Fuseki $fver (TDB2 + stats.opt): -Xmx6g -Xms6g; loaded in $(cat "$DIR/fuseki/load-seconds") s ($f_gb on disk), RSS $f_rss.")
fi

"$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.CompareBench "${REPORTS[@]}" "${INFO[@]}" --out "$OUT"
