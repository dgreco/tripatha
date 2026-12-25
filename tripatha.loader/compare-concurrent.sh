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
# Multi-client HTTP concurrency + peak RSS comparison across Tripatha (RocksDB native), QLever,
# Oxigraph, Apache Jena Fuseki (TDB2), and OpenLink Virtuoso on the 10.1M-triple BSBM Explore mix
# (55 comparable SELECT/CONSTRUCT queries) at 1, 8, and 32 concurrent clients.
#
#   tripatha.loader/compare-concurrent.sh [--engines tripatha,qlever,oxigraph,fuseki,virtuoso] [--clients 1,8,32] [--duration-sec 12] [--warmup-sec 3]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
DIR="$HERE/target/compare/bsbm-28500"
NATIVE="$ROOT/tripatha.standalone/target/tripatha"
OXI="$HOME/.m2/repository/.cache/tripatha-compare/oxigraph_v0.5.14_aarch64_apple"
QSERVER="$(command -v qlever-server || true)"
FJAR="${FUSEKI_JAR:-}"
if [ -z "$FJAR" ]; then
  for p in /opt/homebrew/opt/fuseki/libexec/fuseki-server.jar /usr/local/opt/fuseki/libexec/fuseki-server.jar; do
    if [ -f "$p" ]; then FJAR="$p"; break; fi
  done
fi
virtuoso_tool() {
  local name="$1" p
  if [ -n "${VIRTUOSO_BIN:-}" ] && [ -x "$VIRTUOSO_BIN/$name" ]; then
    printf '%s' "$VIRTUOSO_BIN/$name"; return 0
  fi
  for p in "/opt/homebrew/opt/virtuoso/bin/$name" "/usr/local/opt/virtuoso/bin/$name"; do
    if [ -x "$p" ]; then printf '%s' "$p"; return 0; fi
  done
  if [ "$name" = "isql" ]; then
    for p in isql-vt isql-v isql; do
      if command -v "$p" >/dev/null 2>&1; then command -v "$p"; return 0; fi
    done
  elif command -v "$name" >/dev/null 2>&1; then
    command -v "$name"; return 0
  fi
  echo "OpenLink Virtuoso $name not found (brew install virtuoso or set VIRTUOSO_BIN)" >&2
  return 1
}
BENCH_CP="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

engines="tripatha,qlever,oxigraph,fuseki,virtuoso"
clients="1,8,32"
duration=12
warmup=3
queries_subdir="queries-explore"
table_prefix="bsbm_"
exclude_prefix="E09"
while [ $# -gt 0 ]; do
  case "$1" in
    --dir) DIR="$2"; shift ;;
    --queries) queries_subdir="$2"; shift ;;
    --table-prefix) table_prefix="$2"; shift ;;
    --exclude-prefix) exclude_prefix="$2"; shift ;;
    --engines) engines="$2"; shift ;;
    --clients) clients="$2"; shift ;;
    --duration-sec) duration="$2"; shift ;;
    --warmup-sec) warmup="$2"; shift ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
case "$DIR" in
  /*) ;;
  *) DIR="$PWD/$DIR" ;;
esac
QUERIES_DIR="$DIR/$queries_subdir"
exclude_args=()
if [ -n "$exclude_prefix" ]; then exclude_args=(--exclude-prefix "$exclude_prefix"); fi

has() {
  case ",$engines," in
    *",$1,"*) return 0 ;;
    *) return 1 ;;
  esac
}

OUT="$DIR/reports-concurrent/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT" "$HERE/target/compare/logs"
CLONE="$HERE/target/compare/tripatha-conc-store"
PORT_VIRTUOSO=7125
PORT_VIRTUOSO_SQL=17125
vbin=""
visql=""
if has virtuoso; then
  vbin="$(virtuoso_tool virtuoso-t)"
  visql="$(virtuoso_tool isql)"
fi
pid=""
current_engine=""
cleanup() {
  if [ -n "$pid" ]; then
    if [ "$current_engine" = "virtuoso" ] && [ -n "$visql" ]; then
      "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
    else
      kill "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$CLONE"
}
trap cleanup EXIT

wait_ready() {
  local i
  for i in $(seq 1 120); do
    if curl -sf -o /dev/null -X POST -H 'Content-Type: application/sparql-query' -H 'Accept: text/tab-separated-values, */*;q=0.1' \
        --data-binary 'SELECT ?x WHERE { BIND(1 AS ?x) }' "$2"; then
      return 0
    fi
    sleep 1
  done
  echo "$1 failed to start" >&2
  exit 1
}

stop() {
  if [ "${1:-$current_engine}" = "virtuoso" ] && [ -n "$visql" ]; then
    "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
  else
    kill "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
  pid=""
  current_engine=""
}

tsvs=()
if has tripatha; then
  echo "=== Tripatha (RocksDB native, adaptive-lookups) ==="
  rm -rf "$CLONE"
  if [ "$(uname -s)" = Darwin ]; then cp -cR "$DIR/tripatha" "$CLONE"; else cp -R --reflink=auto "$DIR/tripatha" "$CLONE"; fi
  "$NATIVE" -Xmx6g -Xms6g --server.address=127.0.0.1 --server.port=7121 --logging.level.root=warn \
    --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$CLONE" "--tripatha.table-prefix=$table_prefix" \
    --tripatha.entity-index=true --tripatha.sparql.query-timeout=30s > "$HERE/target/compare/logs/conc-tripatha.log" 2>&1 &
  pid=$!
  wait_ready tripatha "http://127.0.0.1:7121/sparql"
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.ConcurrentCompareBench \
    --engine tripatha --endpoint "http://127.0.0.1:7121/sparql" --queries "$QUERIES_DIR" \
    ${exclude_args[@]+"${exclude_args[@]}"} --clients "$clients" --warmup-sec "$warmup" --duration-sec "$duration" \
    --pid "$pid" --out "$OUT/tripatha.tsv"
  stop
  rm -rf "$CLONE"
  tsvs+=("$OUT/tripatha.tsv")
fi

if has qlever; then
  echo "=== QLever v0.7.0 (cache disabled: -c 0B -k 0 -j 32) ==="
  (cd "$DIR/qlever" && exec "$QSERVER" -i index -p 7122 -m 6G -s 30s -c 0B -k 0 -j 32) \
    > "$HERE/target/compare/logs/conc-qlever.log" 2>&1 &
  pid=$!
  wait_ready qlever "http://127.0.0.1:7122/"
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.ConcurrentCompareBench \
    --engine qlever --endpoint "http://127.0.0.1:7122/" --queries "$QUERIES_DIR" \
    ${exclude_args[@]+"${exclude_args[@]}"} --clients "$clients" --warmup-sec "$warmup" --duration-sec "$duration" \
    --pid "$pid" --out "$OUT/qlever.tsv"
  stop
  tsvs+=("$OUT/qlever.tsv")
fi

if has oxigraph; then
  echo "=== Oxigraph 0.5.14 ==="
  "$OXI" serve-read-only --location "$DIR/oxigraph/store" --bind 127.0.0.1:7123 --union-default-graph \
    --timeout-s 30 > "$HERE/target/compare/logs/conc-oxigraph.log" 2>&1 &
  pid=$!
  wait_ready oxigraph "http://127.0.0.1:7123/query"
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.ConcurrentCompareBench \
    --engine oxigraph --endpoint "http://127.0.0.1:7123/query" --queries "$QUERIES_DIR" \
    ${exclude_args[@]+"${exclude_args[@]}"} --clients "$clients" --warmup-sec "$warmup" --duration-sec "$duration" \
    --pid "$pid" --out "$OUT/oxigraph.tsv"
  stop
  tsvs+=("$OUT/oxigraph.tsv")
fi

if has fuseki; then
  fver="$("$JAVA_BIN" -jar "$FJAR" --version 2>&1 | head -1 | awk '{ print $NF }')"
  echo "=== Apache Jena Fuseki $fver (TDB2 + stats.opt, -Xmx6g -Xms6g) ==="
  FUSEKI_BASE="$DIR/fuseki/run" "$JAVA_BIN" -Xmx6g -Xms6g -jar "$FJAR" --tdb2 --loc="$DIR/fuseki/store" \
    --port 7124 --localhost --timeout=30000 /ds > "$HERE/target/compare/logs/conc-fuseki.log" 2>&1 &
  pid=$!
  wait_ready fuseki "http://127.0.0.1:7124/ds/query"
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.ConcurrentCompareBench \
    --engine fuseki --endpoint "http://127.0.0.1:7124/ds/query" --queries "$QUERIES_DIR" \
    ${exclude_args[@]+"${exclude_args[@]}"} --clients "$clients" --warmup-sec "$warmup" --duration-sec "$duration" \
    --pid "$pid" --out "$OUT/fuseki.tsv"
  stop
  tsvs+=("$OUT/fuseki.tsv")
fi

if has virtuoso; then
  vdir="$DIR/virtuoso"
  if [ ! -f "$vdir/ready" ]; then
    echo "Virtuoso BSBM store not found at $vdir; run tripatha.loader/compare-bsbm.sh --engines tripatha,virtuoso first." >&2
    exit 1
  fi
  vmem="${VIRTUOSO_MEMORY_GB:-6}"
  nbuf=$((vmem * 120000))
  dbuf=$((vmem * 90000))
  vgraph="http://tripatha.org/bench/default"
  cat > "$vdir/virtuoso-conc.ini" <<EOF
[Database]
DatabaseFile = $vdir/virtuoso.db
ErrorLogFile = $vdir/virtuoso.log
LockFile = $vdir/virtuoso.lck
TransactionFile = $vdir/virtuoso.trx
xa_persistent_file = $vdir/virtuoso.pxa
MaxCheckpointRemap = 20000
Striping = 0
TempStorage = TempDatabase

[TempDatabase]
DatabaseFile = $vdir/virtuoso-temp.db
TransactionFile = $vdir/virtuoso-temp.trx
MaxCheckpointRemap = 20000
Striping = 0

[Parameters]
ServerPort = 127.0.0.1:$PORT_VIRTUOSO_SQL
LiteMode = 0
DisableUnixSocket = 1
DisableTcpSocket = 0
ServerThreads = 64
CheckpointInterval = 60
O_DIRECT = 0
NumberOfBuffers = $nbuf
MaxDirtyBuffers = $dbuf
DirsAllowed = ., $vdir, $DIR

[HTTPServer]
ServerPort = 127.0.0.1:$PORT_VIRTUOSO
ServerRoot = $vdir
ServerThreads = 64
MaxKeepAlives = 64
Charset = UTF-8

[URIQA]
DynamicLocal = 0
DefaultHost = 127.0.0.1:$PORT_VIRTUOSO

[SPARQL]
ResultSetMaxRows = 10000000
MaxQueryExecutionTime = 30
DefaultGraph = $vgraph
EOF
  vver="$("$vbin" "-?" 2>&1 | awk '/Version/ { print $2; exit }' || true)"
  echo "=== OpenLink Virtuoso ${vver:-7} (${vmem}G buffer pool) ==="
  current_engine="virtuoso"
  "$vbin" +configfile "$vdir/virtuoso-conc.ini" +foreground > "$HERE/target/compare/logs/conc-virtuoso.log" 2>&1 &
  pid=$!
  wait_ready virtuoso "http://127.0.0.1:$PORT_VIRTUOSO/sparql?default-graph-uri=http%3A%2F%2Ftripatha.org%2Fbench%2Fdefault"
  "$JAVA_BIN" -cp "$BENCH_CP" org.tripatha.loader.bench.ConcurrentCompareBench \
    --engine virtuoso --endpoint "http://127.0.0.1:$PORT_VIRTUOSO/sparql?default-graph-uri=http%3A%2F%2Ftripatha.org%2Fbench%2Fdefault" \
    --queries "$QUERIES_DIR" ${exclude_args[@]+"${exclude_args[@]}"} --clients "$clients" \
    --warmup-sec "$warmup" --duration-sec "$duration" --pid "$pid" --out "$OUT/virtuoso.tsv"
  stop virtuoso
  tsvs+=("$OUT/virtuoso.tsv")
fi

echo "Results saved in $OUT"
first=true
for f in "${tsvs[@]}"; do
  if $first; then cat "$f"; first=false; else tail -n +2 "$f"; fi
done
