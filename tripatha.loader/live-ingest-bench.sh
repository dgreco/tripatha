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
# Apples-to-apples live HTTP POST (application/n-triples) ingestion benchmark comparing Tripatha
# (RocksDB standalone), Oxigraph, Apache Jena Fuseki (TDB2), and OpenLink Virtuoso on the same
# slice of WatDiv SF100. (QLever is omitted because qlever-index is offline-only.)
#
#   tripatha.loader/live-ingest-bench.sh [--triples 1000000] [--batch 100000]
#                                        [--engines tripatha,oxigraph,fuseki,virtuoso] [--entity-index true|false]
set -eu

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

triples=1000000
batch=100000
engines=tripatha,oxigraph,fuseki,virtuoso
entity_index=true
scale=100
while [ $# -gt 0 ]; do
  case "$1" in
    --triples) triples="$2"; shift ;;
    --batch) batch="$2"; shift ;;
    --engines) engines="$2"; shift ;;
    --entity-index) entity_index="$2"; shift ;;
    --scale) scale="$2"; shift ;;
    --help|-h)
      awk 'NR > 16 && /^set -eu/ { exit } NR > 16 { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
      exit 0 ;;
    *) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
  esac
  shift
done

has() {
  case ",$engines," in
    *",$1,"*) return 0 ;;
    *) return 1 ;;
  esac
}

java_bin="${JAVA_HOME:+$JAVA_HOME/bin/}java"
data="${COMPARE_DIR:-$HERE/target/compare}/watdiv-sf$scale/data.nt.gz"
if [ ! -f "$data" ]; then
  echo "WatDiv dataset not found at $data; run tripatha.loader/compare.sh --scale $scale first." >&2
  exit 1
fi

OXI="${OXIGRAPH:-$HOME/.m2/repository/.cache/tripatha-compare/oxigraph_v0.5.14_aarch64_apple}"
FJAR="${FUSEKI_JAR:-/opt/homebrew/opt/fuseki/libexec/fuseki-server.jar}"
TRIPATHA_BIN="${TRIPATHA_NATIVE:-$ROOT/tripatha.standalone/target/tripatha}"
TRIPATHA_JAR="$(ls -t "$ROOT"/tripatha.standalone/target/tripatha-*-SNAPSHOT.jar "$ROOT"/tripatha.standalone/target/tripatha-[0-9]*.jar 2>/dev/null | grep -v original | head -n 1 || true)"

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

VBIN=""
VISQL=""
if has virtuoso; then
  VBIN="$(virtuoso_tool virtuoso-t)"
  VISQL="$(virtuoso_tool isql)"
fi

tmp="$(mktemp -d "${TMPDIR:-/tmp}/tripatha-live-ingest.XXXXXX")"
pid=""
current_kind=""
PORT_VIRTUOSO_SQL=17215
cleanup() {
  if [ -n "$pid" ]; then
    if [ "$current_kind" = "virtuoso" ] && [ -n "$VISQL" ]; then
      "$VISQL" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
    else
      kill "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT

gzip -dc "$data" | head -n "$triples" > "$tmp/all.nt" || true
actual="$(wc -l < "$tmp/all.nt" | tr -d ' ')"
split -l "$batch" "$tmp/all.nt" "$tmp/chunk_"
chunks="$(ls "$tmp"/chunk_* | wc -l | tr -d ' ')"
echo "Dataset: $actual N-Triples ($(du -h "$tmp/all.nt" | awk '{print $1}')), batched as ${chunks}x${batch}"
echo ""
printf "| %-28s | %12s | %14s | %12s | %14s |\n" "Engine" "1x POST (s)" "1x triples/s" "Batched (s)" "Batched t/s"
printf "|------------------------------|-------------:|---------------:|-------------:|---------------:|\n"

measure_engine() {
  local label="$1"
  local kind="$2"
  local t_one="" r_one="" t_bat="" r_bat=""
  for mode in one batch; do
    local dir="$tmp/$kind-$mode"
    mkdir -p "$dir"
    local port url qurl
    case "$kind" in
      oxigraph)
        port=7213
        url="http://127.0.0.1:$port/store?default"
        qurl="http://127.0.0.1:$port/query"
        "$OXI" serve --location "$dir" --bind "127.0.0.1:$port" > "$tmp/$kind-$mode.log" 2>&1 &
        pid=$! ;;
      fuseki)
        port=7214
        mkdir -p "$dir/tdb2" "$dir/fuseki-base"
        url="http://127.0.0.1:$port/ds/data?default"
        qurl="http://127.0.0.1:$port/ds/sparql"
        FUSEKI_BASE="$dir/fuseki-base" "$java_bin" -Xms4g -Xmx4g -jar "$FJAR" --tdb2 --port="$port" --loc="$dir/tdb2" --update /ds > "$tmp/$kind-$mode.log" 2>&1 &
        pid=$! ;;
      tripatha)
        port=7211
        url="http://127.0.0.1:$port/sparql/data"
        qurl="http://127.0.0.1:$port/sparql"
        if [ -x "$TRIPATHA_BIN" ] && [ "${TRIPATHA_USE_JAR:-false}" != true ]; then
          "$TRIPATHA_BIN" -Xms4g -Xmx4g --server.port="$port" \
            --tripatha.backend=rocksdb --tripatha.rocksdb.path="$dir" \
            --tripatha.table-prefix=live_ --tripatha.entity-index="$entity_index" \
            > "$tmp/$kind-$mode.log" 2>&1 &
        else
          "$java_bin" --enable-native-access=ALL-UNNAMED -Xms4g -Xmx4g -jar "$TRIPATHA_JAR" --server.port="$port" \
            --tripatha.backend=rocksdb --tripatha.rocksdb.path="$dir" \
            --tripatha.table-prefix=live_ --tripatha.entity-index="$entity_index" \
            > "$tmp/$kind-$mode.log" 2>&1 &
        fi
        pid=$! ;;
      virtuoso)
        port=7215
        local vgraph="http://tripatha.org/bench/default"
        local vmem="${VIRTUOSO_MEMORY_GB:-4}"
        local nbuf=$((vmem * 120000))
        local dbuf=$((vmem * 90000))
        url="http://127.0.0.1:$port/sparql-graph-crud?graph-uri=http%3A%2F%2Ftripatha.org%2Fbench%2Fdefault"
        qurl="http://127.0.0.1:$port/sparql"
        cat > "$dir/virtuoso.ini" <<EOF
[Database]
DatabaseFile = $dir/virtuoso.db
ErrorLogFile = $dir/virtuoso.log
LockFile = $dir/virtuoso.lck
TransactionFile = $dir/virtuoso.trx
xa_persistent_file = $dir/virtuoso.pxa
MaxCheckpointRemap = 20000
Striping = 0
TempStorage = TempDatabase

[TempDatabase]
DatabaseFile = $dir/virtuoso-temp.db
TransactionFile = $dir/virtuoso-temp.trx
MaxCheckpointRemap = 20000
Striping = 0

[Parameters]
ServerPort = 127.0.0.1:$PORT_VIRTUOSO_SQL
LiteMode = 0
DisableUnixSocket = 1
DisableTcpSocket = 0
ServerThreads = 32
CheckpointInterval = 60
O_DIRECT = 0
NumberOfBuffers = $nbuf
MaxDirtyBuffers = $dbuf
DirsAllowed = ., $dir

[HTTPServer]
ServerPort = 127.0.0.1:$port
ServerRoot = $dir
ServerThreads = 32
MaxKeepAlives = 10
Charset = UTF-8

[URIQA]
DynamicLocal = 0
DefaultHost = 127.0.0.1:$port

[SPARQL]
ResultSetMaxRows = 10000000
MaxQueryExecutionTime = 300
DefaultGraph = $vgraph
EOF
        current_kind="virtuoso"
        "$VBIN" +configfile "$dir/virtuoso.ini" +foreground > "$tmp/$kind-$mode.log" 2>&1 &
        pid=$!
        for _ in $(seq 1 120); do
          if "$VISQL" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="status();" >/dev/null 2>&1; then break; fi
          sleep 0.25
        done
        "$VISQL" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="DB.DBA.USER_GRANT_ROLE ('SPARQL', 'SPARQL_UPDATE');" >/dev/null 2>&1 || true ;;
    esac
    for _ in $(seq 1 300); do
      if curl -sf "${qurl}?query=ASK%7B%7D" >/dev/null 2>&1; then break; fi
      sleep 0.1
    done
    local t0 t1 dt rate cnt
    t0="$(python3 -c 'import time; print(time.perf_counter())')"
    if [ "$mode" = one ]; then
      curl -sS -f -X POST -H 'Content-Type: application/n-triples' --data-binary @"$tmp/all.nt" "$url" >/dev/null
    else
      for f in "$tmp"/chunk_*; do
        curl -sS -f -X POST -H 'Content-Type: application/n-triples' --data-binary @"$f" "$url" >/dev/null
      done
    fi
    t1="$(python3 -c 'import time; print(time.perf_counter())')"
    if [ "$kind" = "virtuoso" ]; then
      cnt="$(curl -sf -H 'Accept: text/tab-separated-values, */*;q=0.1' --data-urlencode 'default-graph-uri=http://tripatha.org/bench/default' --data-urlencode 'query=SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }' "$qurl" | tail -n 1 | tr -d '"\r' | cut -d'^' -f1)"
    else
      cnt="$(curl -sf -H 'Accept: text/tab-separated-values, */*;q=0.1' --data-urlencode 'query=SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }' "$qurl" | tail -n 1 | tr -d '"\r' | cut -d'^' -f1)"
    fi
    if [ "$cnt" != "$actual" ]; then
      echo "ERROR: $label ($mode) count=$cnt, expected $actual" >&2
      exit 1
    fi
    dt="$(python3 -c "print(f'{$t1-$t0:.2f}')")"
    rate="$(python3 -c "print(f'{$actual/($t1-$t0):,.0f}')")"
    if [ "$mode" = one ]; then
      t_one="$dt"; r_one="$rate"
    else
      t_bat="$dt"; r_bat="$rate"
    fi
    if [ "$kind" = "virtuoso" ] && [ -n "$VISQL" ]; then
      "$VISQL" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
    else
      kill "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
    pid=""
    current_kind=""
  done
  printf "| %-28s | %12s | %14s | %12s | %14s |\n" "$label" "$t_one" "$r_one" "$t_bat" "$r_bat"
}

if has tripatha; then
  measure_engine "Tripatha (entity=$entity_index)" tripatha
fi
if has oxigraph; then
  measure_engine "Oxigraph (RocksDB)" oxigraph
fi
if has fuseki; then
  measure_engine "Apache Jena Fuseki (TDB2)" fuseki
fi
if has virtuoso; then
  measure_engine "OpenLink Virtuoso" virtuoso
fi
