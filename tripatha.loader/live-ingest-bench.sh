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
# (RocksDB standalone), Oxigraph, and Apache Jena Fuseki (TDB2) on the same slice of WatDiv SF100.
# (QLever is omitted because qlever-index is offline-only.)
#
#   tripatha.loader/live-ingest-bench.sh [--triples 1000000] [--batch 100000]
#                                        [--engines tripatha,oxigraph,fuseki] [--entity-index true|false]
set -eu

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

triples=1000000
batch=100000
engines=tripatha,oxigraph,fuseki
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

tmp="$(mktemp -d "${TMPDIR:-/tmp}/tripatha-live-ingest.XXXXXX")"
pid=""
cleanup() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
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
        url="http://127.0.0.1:$port/ds/data?default"
        qurl="http://127.0.0.1:$port/ds/sparql"
        FUSEKI_BASE="$dir/fuseki-base" "$java_bin" -Xms4g -Xmx4g -jar "$FJAR" --port="$port" --loc="$dir/tdb2" --update /ds > "$tmp/$kind-$mode.log" 2>&1 &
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
    esac
    for _ in $(seq 1 120); do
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
    cnt="$(curl -sf -H 'Accept: text/tab-separated-values' --data-urlencode 'query=SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }' "$qurl" | tail -n 1 | tr -d '"\r' | cut -d'^' -f1)"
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
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=""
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
