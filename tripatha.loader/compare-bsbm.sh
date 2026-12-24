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
# Compares Tripatha's endpoint on RocksDB with QLever and Oxigraph on the Berlin SPARQL Benchmark
# (BSBM v0.2: Explore and Business Intelligence mixes).
#
#   tripatha.loader/compare-bsbm.sh [--build] [--products 28500] [--suite explore|bi|all]
#                                   [--per-template 5] [--engines tripatha,qlever,oxigraph,fuseki,virtuoso]
#                                   [--only a,b] [--warmup 3] [--runs 10] [--timeout 120] [--out DIR]
#
# - Downloads bsbmtools-v0.2.zip from SourceForge, verifies its SHA-256, and generates the dataset
#   (-pc PRODUCTS; 28500 ≈ 10.1M triples) and deterministic query instances (seed 808080) once under
#   tripatha.loader/target/compare/bsbm-PRODUCTS (COMPARE_DIR overrides the base directory).
# - Loads Tripatha (RocksDB + entity index + value histograms), QLever, and Oxigraph once and serves
#   one engine at a time on 127.0.0.1, measuring with CompareBench (row-count parity verified).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

absolute() {
  case "$1" in
    /*) printf '%s' "$1" ;;
    *) printf '%s' "$PWD/$1" ;;
  esac
}

OXIGRAPH_VERSION=0.5.14
BSBM_ZIP=bsbmtools-v0.2.zip
BSBM_URL="https://downloads.sourceforge.net/project/bsbmtools/bsbmtools/bsbmtools-0.2/$BSBM_ZIP"
BSBM_SHA256=40f5e59baadec3af0014b7647989d3e0fc0476af25e84a4bc9d7f8cd81520aaa
PORT_TRIPATHA=7111
PORT_QLEVER=7112
PORT_OXIGRAPH=7113
PORT_FUSEKI=7114
PORT_VIRTUOSO=7115
PORT_VIRTUOSO_SQL=17115

build=false
products=28500
suite=explore
per_template=5
engines=tripatha,qlever,oxigraph,fuseki,virtuoso
only=""
warmup=3
runs=10
timeout=120
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    --build) build=true ;;
    --help|-h)
      awk 'NR > 16 && /^set -euo/ { exit } NR > 16 { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
      exit 0 ;;
    --products|--suite|--per-template|--engines|--only|--warmup|--runs|--timeout|--out)
      if [ $# -lt 2 ]; then
        echo "missing value for $1" >&2
        exit 2
      fi
      case "$1" in
        --products) products="$2" ;;
        --suite) suite="$2" ;;
        --per-template) per_template="$2" ;;
        --engines) engines="$2" ;;
        --only) only="$2" ;;
        --warmup) warmup="$2" ;;
        --runs) runs="$2" ;;
        --timeout) timeout="$2" ;;
        --out) out="$(absolute "$2")" ;;
      esac
      shift ;;
    *) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
  esac
  shift
done

case "$suite" in
  explore|bi|all) ;;
  *) echo "unknown --suite $suite: explore, bi, or all" >&2; exit 2 ;;
esac

has() {
  case ",$engines," in
    *",$1,"*) return 0 ;;
    *) return 1 ;;
  esac
}
for e in $(printf '%s' "$engines" | tr ',' ' '); do
  case "$e" in
    tripatha|qlever|oxigraph|fuseki|virtuoso) ;;
    *) echo "unknown engine $e: tripatha, qlever, oxigraph, fuseki or virtuoso" >&2; exit 2 ;;
  esac
done

work="$(absolute "${COMPARE_DIR:-$HERE/target/compare}")"
cache="$HOME/.m2/repository/.cache/tripatha-compare"
out="${out:-$work/bsbm-$products/reports-$suite}"
mkdir -p "$work/logs" "$out"

java_bin="java"
if [ -n "${JAVA_HOME:-}" ]; then
  java_bin="$JAVA_HOME/bin/java"
fi

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{ print $1 }'
  else
    shasum -a 256 "$1" | awk '{ print $1 }'
  fi
}

fetch() {
  if [ ! -f "$2" ]; then
    mkdir -p "$(dirname "$2")"
    echo "Downloading $1..." >&2
    curl -sSfL -o "$2.part" "$1"
    if [ "$(sha256_of "$2.part")" != "$3" ]; then
      rm -f "$2.part"
      echo "$1 doesn't have the expected SHA-256" >&2
      exit 1
    fi
    mv "$2.part" "$2"
  fi
}

gigabytes() {
  du -sk "$1" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }'
}

oxigraph_binary() {
  if [ -n "${OXIGRAPH:-}" ]; then
    printf '%s' "$OXIGRAPH"
    return
  fi
  local asset sha file
  case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) asset=aarch64_apple; sha=d4cca380ea1ad39dbd57ab9de5b6a394efc17440b522f7c4030ec12ec907bde6 ;;
    Darwin-x86_64) asset=x86_64_apple; sha=1d15f746a749c6d8fe9a968f2c17083adbea6259992e60ced8a078492e668c67 ;;
    Linux-aarch64) asset=aarch64_linux_gnu; sha=6c5c5b2472a74b658d91360624503f7f0b4cee477c37f74af0d173d1f0745c55 ;;
    Linux-x86_64) asset=x86_64_linux_gnu; sha=0798be325c7dde0faa58392435653736b67bf4c7b897d39267feb20e4d740ae2 ;;
    *) echo "no Oxigraph $OXIGRAPH_VERSION release for $(uname -sm): set OXIGRAPH" >&2; exit 2 ;;
  esac
  file="$cache/oxigraph_v${OXIGRAPH_VERSION}_$asset"
  fetch "https://github.com/oxigraph/oxigraph/releases/download/v$OXIGRAPH_VERSION/oxigraph_v${OXIGRAPH_VERSION}_$asset" "$file" "$sha"
  chmod +x "$file"
  printf '%s' "$file"
}

qlever_tool() {
  if [ -n "${QLEVER_BIN:-}" ]; then
    [ -x "$QLEVER_BIN/$1" ] && printf '%s' "$QLEVER_BIN/$1"
  else
    command -v "$1"
  fi
}

fuseki_jar() {
  if [ -n "${FUSEKI_JAR:-}" ] && [ -f "$FUSEKI_JAR" ]; then
    printf '%s' "$FUSEKI_JAR"; return 0
  fi
  if [ -n "${FUSEKI_HOME:-}" ] && [ -f "$FUSEKI_HOME/fuseki-server.jar" ]; then
    printf '%s' "$FUSEKI_HOME/fuseki-server.jar"; return 0
  fi
  local p
  for p in /opt/homebrew/opt/fuseki/libexec/fuseki-server.jar /usr/local/opt/fuseki/libexec/fuseki-server.jar; do
    if [ -f "$p" ]; then printf '%s' "$p"; return 0; fi
  done
  if command -v fuseki-server >/dev/null 2>&1; then
    local bin dir
    bin="$(command -v fuseki-server)"
    dir="$(cd "$(dirname "$bin")" && pwd)"
    if [ -f "$dir/fuseki-server.jar" ]; then printf '%s' "$dir/fuseki-server.jar"; return 0; fi
  fi
  echo "Apache Jena Fuseki not found (brew install fuseki or set FUSEKI_JAR)" >&2
  return 1
}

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

bsbm_home() {
  local dir="$cache/bsbmtools-0.2"
  if [ ! -f "$dir/lib/bsbm.jar" ]; then
    fetch "$BSBM_URL" "$cache/$BSBM_ZIP" "$BSBM_SHA256"
    rm -rf "$dir"
    unzip -q "$cache/$BSBM_ZIP" -d "$cache"
  fi
  printf '%s' "$dir"
}

if has qlever; then
  qindex="$(qlever_tool qlever-index)"
  qserver="$(qlever_tool qlever-server)"
fi
if has oxigraph; then
  oxigraph="$(oxigraph_binary)"
fi
if has fuseki; then
  fjar="$(fuseki_jar)"
fi
if has virtuoso; then
  vbin="$(virtuoso_tool virtuoso-t)"
  visql="$(virtuoso_tool isql)"
fi

native="${TRIPATHA_NATIVE:-$ROOT/tripatha.standalone/target/tripatha}"
if $build || [ ! -f "$HERE/target/bench.classpath" ]; then
  "$HERE/bench.sh" --build --help > /dev/null
fi
if [ ! -x "$native" ]; then
  echo "Tripatha native executable not found at $native (build with tripatha.standalone/build-optimized.sh or compare.sh --build)" >&2
  exit 2
fi
bench_cp="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

# ---- BSBM data and queries ----

bsbm="$(bsbm_home)"
bsbm_cp="$bsbm/lib/bsbm.jar:$bsbm/lib/jdom.jar:$bsbm/lib/log4j-1.2.12.jar:$bsbm/lib/ssj.jar"
dir="$work/bsbm-$products"
data="$dir/data.nt.gz"
mkdir -p "$dir"

if [ ! -f "$data" ]; then
  echo "Generating BSBM dataset (-pc $products)..." >&2
  (cd "$bsbm" && "$java_bin" -cp "$bsbm_cp" -Xmx4g benchmark.generator.Generator -fc -pc "$products" -s nt -fn "$dir/dataset" -dir "$dir/td_data") >&2
  wc -l "$dir/dataset.nt" | awk '{ print $1 }' > "$dir/statements"
  gzip -1 "$dir/dataset.nt"
  mv "$dir/dataset.nt.gz" "$data"
  sha256_of "$data" > "$dir/data.sha256"
  date -u +%Y-%m-%d > "$dir/generated"
fi

qstamp="$dir/queries-ready-$per_template"
if [ ! -f "$qstamp" ] || [ ! -d "$dir/queries-explore" ] || [ ! -d "$dir/queries-bi" ]; then
  echo "Generating BSBM Explore and BI query instances ($per_template per template, seed 808080)..." >&2
  rm -rf "$dir/queries-explore" "$dir/queries-bi" "$dir/queries-all"
  exporter="$dir/BsbmQueryExport.java"
  cat > "$exporter" <<'EOF'
import benchmark.testdriver.LocalSPARQLParameterPool;
import benchmark.testdriver.Query;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public class BsbmQueryExport {
    public static void main(String[] args) throws Exception {
        File bsbmDir = new File(args[0]);
        File tdData = new File(args[1]);
        Path outDir = Path.of(args[2]);
        int perTemplate = Integer.parseInt(args[3]);
        LocalSPARQLParameterPool pool = new LocalSPARQLParameterPool(tdData, 808080L);
        exportSuite(pool, new File(bsbmDir, "queries/explore"), outDir.resolve("queries-explore"), "E", 12, perTemplate);
        exportSuite(pool, new File(bsbmDir, "queries/bi"), outDir.resolve("queries-bi"), "B", 8, perTemplate);
    }
    private static void exportSuite(LocalSPARQLParameterPool pool, File srcDir, Path outDir,
                                    String prefix, int count, int perTemplate) throws Exception {
        Files.createDirectories(outDir);
        for (int q = 1; q <= count; q++) {
            Query query = new Query(new File(srcDir, "query" + q + ".txt"), new File(srcDir, "query" + q + "desc.txt"), "%");
            for (int i = 1; i <= perTemplate; i++) {
                query.setParameters(pool.getParametersForQuery(query));
                Files.writeString(outDir.resolve(String.format("%s%02d-%02d.rq", prefix, q, i)), query.getQueryString(), StandardCharsets.UTF_8);
            }
        }
    }
}
EOF
  "$java_bin" -cp "$bsbm_cp" "$exporter" "$bsbm" "$dir/td_data" "$dir" "$per_template"
  rm -f "$exporter"
  touch "$qstamp"
fi

if [ "$suite" = "all" ]; then
  qdir_use="$dir/queries-all"
  rm -rf "$qdir_use"
  mkdir -p "$qdir_use"
  cp "$dir/queries-explore/"*.rq "$dir/queries-bi/"*.rq "$qdir_use/"
elif [ "$suite" = "bi" ]; then
  qdir_use="$dir/queries-bi"
else
  qdir_use="$dir/queries-explore"
fi

# ---- load stores once ----

store="$dir/tripatha"
prefix=bsbm_
if has tripatha; then
  data_id="$(cat "$dir/data.sha256")"
  if [ "${TRIPATHA_LOAD:-native}" = "jvm" ]; then
    if [ ! -f "$dir/tripatha-load-seconds" ] || [ ! -d "$store" ]; then
      echo "Loading Tripatha's store (JVM RdfFileLoad)..." >&2
      t0=$(date +%s)
      "$java_bin" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED "-Xmx${TRIPATHA_HEAP:-6g}" \
        -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$bench_cp" org.tripatha.loader.bench.RdfFileLoad \
        --rocksdb-path "$store" --file "$data" --id "$data_id" --table-prefix "$prefix" > "$dir/tripatha-load.log" 2>&1
      echo $(( $(date +%s) - t0 )) > "$dir/tripatha-load-seconds"
    fi
  elif [ ! -f "$dir/tripatha-loaded-id" ] || [ "$(cat "$dir/tripatha-loaded-id")" != "$data_id" ] || [ ! -d "$store" ]; then
    echo "Loading Tripatha's store (native bulk-load)..." >&2
    rm -rf "$store"
    heap="${TRIPATHA_HEAP:-6g}"
    min_heap="${TRIPATHA_MIN_HEAP-$heap}"
    load_args=(--file "$data" --rocksdb-path "$store" --table-prefix "$prefix" --entity-index)
    if [ -n "${TRIPATHA_TEMP_DIR:-}" ]; then load_args+=(--temp-dir "$TRIPATHA_TEMP_DIR"); fi
    if [ -n "${TRIPATHA_BUCKETS:-}" ]; then load_args+=(--buckets "$TRIPATHA_BUCKETS"); fi
    t0=$(date +%s)
    "$native" "-Xmx$heap" ${min_heap:+"-Xms$min_heap"} bulk-load "${load_args[@]}" > "$dir/tripatha-load.log" 2>&1
    echo $(( $(date +%s) - t0 )) > "$dir/tripatha-load-seconds"
    printf '%s\n' "$data_id" > "$dir/tripatha-loaded-id"
  fi
fi

qdir="$dir/qlever"
if has qlever && [ ! -f "$qdir/ready" ]; then
  echo "Building QLever's index..." >&2
  rm -rf "$qdir"
  mkdir -p "$qdir"
  printf '{ "ascii-prefixes-only": false, "num-triples-per-batch": 1000000 }\n' > "$qdir/settings.json"
  t0=$(date +%s)
  (cd "$qdir" && gzip -dc "$data" | "$qindex" -i index -F nt -f - -p true -s settings.json > index.log 2>&1)
  echo $(( $(date +%s) - t0 )) > "$qdir/load-seconds"
  touch "$qdir/ready"
fi

odir="$dir/oxigraph"
if has oxigraph && [ ! -f "$odir/ready" ]; then
  echo "Loading Oxigraph..." >&2
  rm -rf "$odir"
  mkdir -p "$odir"
  t0=$(date +%s)
  gzip -dc "$data" | "$oxigraph" load --location "$odir/store" --format nt > "$odir/load.log" 2>&1
  "$oxigraph" optimize --location "$odir/store" >> "$odir/load.log" 2>&1
  echo $(( $(date +%s) - t0 )) > "$odir/load-seconds"
  touch "$odir/ready"
fi

fdir="$dir/fuseki"
if has fuseki && [ ! -f "$fdir/ready" ]; then
  echo "Loading Apache Jena Fuseki (TDB2 parallel + stats.opt)..." >&2
  rm -rf "$fdir"
  mkdir -p "$fdir"
  fheap="${FUSEKI_HEAP:-6g}"
  t0=$(date +%s)
  "$java_bin" "-Xms$fheap" "-Xmx$fheap" -cp "$fjar" tdb2.tdbloader --loader=parallel --loc="$fdir/store" "$data" > "$fdir/load.log" 2>&1
  if [ -d "$fdir/store/Data-0001" ]; then
    "$java_bin" -Xms2g -Xmx2g -cp "$fjar" tdb2.tdbstats --loc="$fdir/store" > "$fdir/store/Data-0001/stats.opt.tmp" 2>> "$fdir/load.log" &&
      mv "$fdir/store/Data-0001/stats.opt.tmp" "$fdir/store/Data-0001/stats.opt"
  fi
  echo $(( $(date +%s) - t0 )) > "$fdir/load-seconds"
  touch "$fdir/ready"
fi

vdir="$dir/virtuoso"
vgraph="http://tripatha.org/bench/default"
write_virtuoso_ini() {
  local vmem="${VIRTUOSO_MEMORY_GB:-6}"
  local nbuf=$(( vmem * 85000 ))
  local dbuf=$(( vmem * 64000 ))
  cat > "$1/virtuoso.ini" <<EOF
[Database]
DatabaseFile = $1/virtuoso.db
ErrorLogFile = $1/virtuoso.log
LockFile = $1/virtuoso.lck
TransactionFile = $1/virtuoso.trx
xa_persistent_file = $1/virtuoso.pxa
MaxCheckpointRemap = 20000
Striping = 0
TempStorage = TempDatabase

[TempDatabase]
DatabaseFile = $1/virtuoso-temp.db
TransactionFile = $1/virtuoso-temp.trx
MaxCheckpointRemap = 20000
Striping = 0

[Parameters]
ServerPort = 127.0.0.1:$4
LiteMode = 0
DisableUnixSocket = 1
DisableTcpSocket = 0
ServerThreads = 32
CheckpointInterval = 60
O_DIRECT = 0
NumberOfBuffers = $nbuf
MaxDirtyBuffers = $dbuf
DirsAllowed = ., $1, $2

[HTTPServer]
ServerPort = 127.0.0.1:$3
ServerRoot = $1
ServerThreads = 32
MaxKeepAlives = 10
Charset = UTF-8

[URIQA]
DynamicLocal = 0
DefaultHost = 127.0.0.1:$3

[SPARQL]
ResultSetMaxRows = 10000000
MaxQueryExecutionTime = $5
DefaultGraph = $vgraph
EOF
}
if has virtuoso && [ ! -f "$vdir/ready" ]; then
  echo "Loading OpenLink Virtuoso..." >&2
  rm -rf "$vdir"
  mkdir -p "$vdir"
  write_virtuoso_ini "$vdir" "$dir" "$PORT_VIRTUOSO" "$PORT_VIRTUOSO_SQL" "$timeout"
  t0=$(date +%s)
  "$vbin" +configfile "$vdir/virtuoso.ini" +foreground > "$vdir/load-server.log" 2>&1 &
  vpid=$!
  vup=false
  for i in $(seq 1 120); do
    if "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="status();" >/dev/null 2>&1; then vup=true; break; fi
    if ! kill -0 "$vpid" 2>/dev/null; then break; fi
    sleep 1
  done
  if ! $vup; then
    kill "$vpid" 2>/dev/null || true
    echo "Virtuoso failed to start for loading: see $vdir/load-server.log" >&2
    exit 1
  fi
  "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba \
    exec="ld_dir('$dir', '$(basename "$data")', '$vgraph'); rdf_loader_run(); checkpoint;" > "$vdir/load.log" 2>&1 ||
    { "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$vpid" 2>/dev/null || true
      echo "Virtuoso load failed: see $vdir/load.log" >&2; exit 1; }
  "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$vpid" 2>/dev/null || true
  wait "$vpid" 2>/dev/null || true
  echo $(( $(date +%s) - t0 )) > "$vdir/load-seconds"
  touch "$vdir/ready"
fi

# ---- measure one engine at a time ----

clone="$work/tripatha-bsbm-store"
pid=""
rss_mb=""
cleanup() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$clone"
}
trap cleanup EXIT

wait_ready() {
  local i
  for i in $(seq 1 180); do
    if curl -sf -o /dev/null -X POST -H 'Content-Type: application/sparql-query' -H 'Accept: text/tab-separated-values, */*;q=0.1' \
        --data-binary 'SELECT ?x WHERE { BIND(1 AS ?x) }' "$2"; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "$1 stopped: see $work/logs/bsbm-$1.log" >&2
      exit 1
    fi
    sleep 1
  done
  echo "$1 didn't answer within 180 s: see $work/logs/bsbm-$1.log" >&2
  exit 1
}

stop() {
  local kb
  kb="$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ' || echo 0)"
  rss_mb="$(LC_ALL=C awk -v kb="${kb:-0}" 'BEGIN { printf "%.0f MB", kb / 1024 }')"
  if [ "${1:-}" = "virtuoso" ] && [ -n "${visql:-}" ]; then
    "$visql" "127.0.0.1:$PORT_VIRTUOSO_SQL" dba dba exec="shutdown();" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
  else
    kill "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
  pid=""
}

suite_args=(--warmup "$warmup" --runs "$runs" --timeout "$timeout")
if [ -n "$only" ]; then
  suite_args+=(--only "$only")
fi
results="$dir/runs-$suite/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$results"

measure() {
  wait_ready "$1" "$2"
  echo "Measuring $1 on BSBM ($suite)..." >&2
  "$java_bin" -cp "$bench_cp" org.tripatha.loader.bench.CompareBench --queries "$qdir_use" --endpoint "$1=$2" \
    ${3:+--clear "$3"} "${suite_args[@]}" --raw "$results/$1.tsv" > "$work/logs/bsbm-measure-$1.log" 2>&1 ||
    { echo "measuring $1 failed: see $work/logs/bsbm-measure-$1.log" >&2; exit 1; }
  stop "$1"
}

info=(--info "BSBM v0.2 (Berlin SPARQL Benchmark, -pc $products, suite=$suite): $(cat "$dir/statements") statements generated on $(cat "$dir/generated"), $per_template instances per template (seed 808080).")
reports=()

if has tripatha; then
  rm -rf "$clone"
  if [ "$(uname -s)" = Darwin ]; then
    cp -cR "$store" "$clone"
  else
    cp -R --reflink=auto "$store" "$clone"
  fi
  heap="${TRIPATHA_HEAP:-6g}"
  min_heap="${TRIPATHA_MIN_HEAP-$heap}"
  textra=()
  read -r -a textra <<< "${TRIPATHA_ARGS:-}"
  "$native" "-Xmx$heap" ${min_heap:+"-Xms$min_heap"} --server.address=127.0.0.1 --server.port=$PORT_TRIPATHA --logging.level.root=warn \
    --tripatha.backend=rocksdb "--tripatha.rocksdb.path=$clone" "--tripatha.table-prefix=$prefix" --tripatha.entity-index=true \
    "--tripatha.sparql.query-timeout=${timeout}s" ${textra[@]+"${textra[@]}"} > "$work/logs/bsbm-tripatha.log" 2>&1 &
  pid=$!
  measure tripatha "http://127.0.0.1:$PORT_TRIPATHA/sparql"
  rm -rf "$clone"
  reports+=(--result "$results/tripatha.tsv")
  info+=(--info "Tripatha $(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo "(no git)"): native executable, -Xmx$heap${min_heap:+ -Xms$min_heap}, loaded in $(cat "$dir/tripatha-load-seconds") s ($(gigabytes "$store") on disk), RSS after run $rss_mb.")
fi

if has qlever; then
  qmemory="${QLEVER_MEMORY:-6G}"
  qextra=()
  read -r -a qextra <<< "${QLEVER_SERVER_ARGS:-}"
  (cd "$qdir" && exec "$qserver" -i index -p $PORT_QLEVER -m "$qmemory" -s "${timeout}s" ${qextra[@]+"${qextra[@]}"}) \
    > "$work/logs/bsbm-qlever.log" 2>&1 &
  pid=$!
  measure qlever "http://127.0.0.1:$PORT_QLEVER/" "http://127.0.0.1:$PORT_QLEVER/?cmd=clear-cache"
  reports+=(--result "$results/qlever.tsv")
  info+=(--info "QLever $("$qserver" --version 2>&1 | head -1 | awk '{ print $NF }'): qlever-server -m $qmemory, cache cleared before every run; index built in $(cat "$qdir/load-seconds") s ($(gigabytes "$qdir") on disk), RSS after run $rss_mb.")
fi

if has oxigraph; then
  "$oxigraph" serve-read-only --location "$odir/store" --bind "127.0.0.1:$PORT_OXIGRAPH" --union-default-graph \
    --timeout-s "$timeout" > "$work/logs/bsbm-oxigraph.log" 2>&1 &
  pid=$!
  measure oxigraph "http://127.0.0.1:$PORT_OXIGRAPH/query"
  reports+=(--result "$results/oxigraph.tsv")
  info+=(--info "Oxigraph $OXIGRAPH_VERSION: serve-read-only --union-default-graph; loaded and optimized in $(cat "$odir/load-seconds") s ($(gigabytes "$odir/store") on disk), RSS after run $rss_mb.")
fi

if has fuseki; then
  fheap="${FUSEKI_HEAP:-6g}"
  fver="$("$java_bin" -jar "$fjar" --version 2>&1 | head -1 | awk '{ print $NF }')"
  FUSEKI_BASE="$fdir/run" "$java_bin" "-Xmx$fheap" "-Xms$fheap" -jar "$fjar" --tdb2 --loc="$fdir/store" \
    --port "$PORT_FUSEKI" --localhost --timeout="$((timeout * 1000))" /ds > "$work/logs/bsbm-fuseki.log" 2>&1 &
  pid=$!
  measure fuseki "http://127.0.0.1:$PORT_FUSEKI/ds/query"
  reports+=(--result "$results/fuseki.tsv")
  info+=(--info "Apache Jena Fuseki $fver (TDB2 + stats.opt): -Xmx$fheap -Xms$fheap; loaded in $(cat "$fdir/load-seconds") s ($(gigabytes "$fdir/store") on disk), RSS after run $rss_mb.")
fi

if has virtuoso; then
  vmem="${VIRTUOSO_MEMORY_GB:-6}"
  write_virtuoso_ini "$vdir" "$dir" "$PORT_VIRTUOSO" "$PORT_VIRTUOSO_SQL" "$timeout"
  "$vbin" +configfile "$vdir/virtuoso.ini" +foreground > "$work/logs/bsbm-virtuoso.log" 2>&1 &
  pid=$!
  vver="$("$vbin" "-?" 2>&1 | awk '/Version/ { print $2; exit }' || true)"
  measure virtuoso "http://127.0.0.1:$PORT_VIRTUOSO/sparql?default-graph-uri=http%3A%2F%2Ftripatha.org%2Fbench%2Fdefault"
  reports+=(--result "$results/virtuoso.tsv")
  info+=(--info "OpenLink Virtuoso ${vver:-7}: ${vmem}G buffer pool; loaded in $(cat "$vdir/load-seconds") s ($(gigabytes "$vdir") on disk), RSS after run $rss_mb.")
fi

cd "$HERE"
"$java_bin" -cp "$bench_cp" org.tripatha.loader.bench.CompareBench "${reports[@]}" "${info[@]}" \
  --info "Each engine's results: $results." --out "$out"
