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
# Compares Tripatha's endpoint on RocksDB with QLever and Oxigraph on a standard benchmark, WatDiv
# (ARCH.md 20.1). See tripatha.loader/README.md for the installation on macOS and Linux.
#
#   tripatha.loader/compare.sh [--check] [--build] [--scale 100] [--per-template 5] [--engines tripatha,qlever,oxigraph,fuseki,virtuoso]
#                              [--only a,b] [--warmup 3] [--runs 10] [--timeout 120] [--out DIR]
#
# --check only checks that everything it needs is installed, and says how to install what isn't;
# every run starts with the same check.
#
# --scale is WatDiv's scale factor (100: about 10M triples), --per-template the queries generated
# from each of its 20 basic templates. Each scale lives in a directory of its own under
# tripatha.loader/target/compare (COMPARE_DIR names another), with the data, the queries and every
# engine's store; they are built once and reused. The reports go there too, unless --out says
# otherwise. --build rebuilds Tripatha first: the modules, and the endpoint's native executable.
#
# - The WatDiv generator is downloaded from the University of Waterloo, checked against its SHA-256
#   and built (it needs Boost and a C++ compiler); it writes the data and the queries once.
# - Tripatha loads the data into a RocksDB store (RdfFileLoad), QLever builds its index and
#   Oxigraph loads and optimizes a store, from the same file.
# - One engine at a time is served and measured, alone on the machine, then stopped. Tripatha is
#   the endpoint's native executable (tripatha.standalone, GraalVM native-image, RocksDB inside); it
#   serves a clone of its store, so nothing it writes reaches the original. QLever and Oxigraph
#   serve theirs read-only. All listen on 127.0.0.1.
# - CompareBench measures each one (its results go to target/compare/runs), then compares them:
#   the same statements, the same rows, and a Markdown and a CSV report.
#
# QLever: qlever-index and qlever-server on the PATH, or QLEVER_BIN naming their directory.
# Oxigraph: a pinned release, downloaded to ~/.m2/repository/.cache/tripatha-compare (OXIGRAPH names
# another binary). Boost for WatDiv: BOOST_HOME, else Homebrew's on macOS, else the system's.
# Tripatha's native executable needs GraalVM for JDK 25 (JAVA_HOME) to build. With Oracle GraalVM it
# is the profile-guided build (tripatha.standalone/build-optimized.sh, trained on the join benchmark,
# never on WatDiv; TRIPATHA_PGO=false builds the default one), and the report says which it measured.
# Memory: TRIPATHA_HEAP (6g, -Xmx), TRIPATHA_MIN_HEAP (-Xms, the heap by default: its Serial
# collector sizes the young generation from it; TRIPATHA_MIN_HEAP= leaves it out) and QLEVER_MEMORY (6G).
# TRIPATHA_ARGS adds endpoint settings (--tripatha.join-lookup-threads=1, say), QLEVER_SERVER_ARGS
# options to qlever-server. TRIPATHA_NATIVE names another executable to serve instead of the one
# built here (it takes the same arguments; it is never built, even with --build).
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
WATDIV_TAR=watdiv_v06.tar
WATDIV_SHA256=fb8d930b74b3fbc8f948101bfaf658a90d2f74002f1fefda465c45ffd33a71d2
WATDIV_TEMPLATES="L1 L2 L3 L4 L5 S1 S2 S3 S4 S5 S6 S7 F1 F2 F3 F4 F5 C1 C2 C3"
PORT_TRIPATHA=7101
PORT_QLEVER=7102
PORT_OXIGRAPH=7103
PORT_FUSEKI=7104
PORT_VIRTUOSO=7105
PORT_VIRTUOSO_SQL=17105

build=false
check_only=false
scale=100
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
    --check) check_only=true ;;
    --help|-h)
      awk 'NR > 16 && /^set -euo/ { exit } NR > 16 { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
      exit 0 ;;
    --scale|--per-template|--engines|--only|--warmup|--runs|--timeout|--out)
      if [ $# -lt 2 ]; then
        echo "missing value for $1" >&2
        exit 2
      fi
      case "$1" in
        --scale) scale="$2" ;;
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
out="${out:-$work}"
mkdir -p "$work/logs" "$out"

java_bin="java"
if [ -n "${JAVA_HOME:-}" ]; then
  java_bin="$JAVA_HOME/bin/java"
fi

sha256_of() { # FILE
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{ print $1 }'
  else
    shasum -a 256 "$1" | awk '{ print $1 }'
  fi
}

fetch() { # URL FILE SHA256: downloads once, and keeps the file only if its digest is the expected one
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

gigabytes() { # DIR
  du -sk "$1" | LC_ALL=C awk '{ printf "%.2f GB", $1 / 1048576 }'
}

# ---- the engines' programs ----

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

qlever_tool() { # NAME: its path, or nothing (and a failure) if it isn't installed
  if [ -n "${QLEVER_BIN:-}" ]; then
    [ -x "$QLEVER_BIN/$1" ] && printf '%s' "$QLEVER_BIN/$1"
  else
    command -v "$1"
  fi
}

fuseki_jar() { # path to fuseki-server.jar, or non-zero if Apache Jena Fuseki isn't installed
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
  return 1
}

virtuoso_tool() { # NAME: virtuoso-t or isql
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
  return 1
}

boost_prefix() { # BOOST_HOME, else Homebrew's on macOS, else nothing (the system's paths)
  if [ -n "${BOOST_HOME:-}" ]; then
    printf '%s' "$BOOST_HOME"
  elif [ "$(uname -s)" = Darwin ] && command -v brew >/dev/null 2>&1; then
    brew --prefix boost 2>/dev/null || true
  fi
}

# WatDiv publishes no license, so it is never part of this repository: it is downloaded from its
# publisher and built here. It reads the dictionary /usr/share/dict/words.
watdiv_binary() {
  if has fuseki; then
    if ! fuseki_jar >/dev/null 2>&1; then
      if $mac; then
        missing+=("Apache Jena Fuseki: brew install fuseki (or set FUSEKI_JAR, or omit fuseki from --engines)")
      else
        missing+=("Apache Jena Fuseki: download apache-jena-fuseki and set FUSEKI_JAR=.../fuseki-server.jar (or omit fuseki from --engines)")
      fi
    fi
  fi
  local tree="$cache/watdiv-v06"
  local bin="$tree/watdiv/bin/Release/watdiv"
  if [ -x "$bin" ]; then
    printf '%s' "$bin"
    return
  fi
  if [ ! -f /usr/share/dict/words ]; then
    echo "WatDiv needs the word list /usr/share/dict/words: see tripatha.loader/README.md" >&2
    exit 2
  fi
  fetch "https://dsg.uwaterloo.ca/watdiv/$WATDIV_TAR" "$cache/$WATDIV_TAR" "$WATDIV_SHA256"
  local boost
  boost="$(boost_prefix)"
  local flags=()
  if [ -n "$boost" ]; then
    flags=(-I"$boost/include" -L"$boost/lib")
  fi
  echo "Building WatDiv..." >&2
  rm -rf "$tree"
  mkdir -p "$tree"
  tar -xf "$cache/$WATDIV_TAR" -C "$tree"
  # C++14: the code uses std::random_shuffle, which C++17 removed.
  (cd "$tree/watdiv" && mkdir -p bin/Release &&
    "${CXX:-c++}" -std=c++14 -O2 -w -Iinclude ${flags[@]+"${flags[@]}"} src/dictionary.cpp src/model.cpp src/statistics.cpp \
      src/volatility_gen.cpp -lboost_date_time -o bin/Release/watdiv) >&2 ||
    { echo "WatDiv didn't build: is Boost installed? See tripatha.loader/README.md" >&2; exit 2; }
  printf '%s' "$bin"
}

# ---- what it needs ----

native="$ROOT/tripatha.standalone/target/tripatha"
own_native=true
if [ -n "${TRIPATHA_NATIVE:-}" ]; then
  native="$(absolute "$TRIPATHA_NATIVE")"
  own_native=false
fi
native_image=""
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/native-image" ]; then
  native_image="$JAVA_HOME/bin/native-image"
elif command -v native-image >/dev/null 2>&1; then
  native_image="$(command -v native-image)"
fi

# Every missing piece at once, with how to install it here.
preflight() {
  local missing=()
  local mac=false
  if [ "$(uname -s)" = Darwin ]; then
    mac=true
  fi
  local v
  v="$("$java_bin" -version 2>&1 | head -1 | sed -E 's/.*version "([0-9]+).*/\1/')" || true
  case "$v" in
    ''|*[!0-9]*) missing+=("a JDK 25, with JAVA_HOME set: GraalVM for JDK 25 (https://www.graalvm.org/downloads/)") ;;
    *) if [ "$v" -lt 25 ]; then missing+=("Java 25 or later; JAVA_HOME has Java $v"); fi ;;
  esac
  if $build || { $own_native && [ ! -x "$native" ]; } || [ ! -f "$HERE/target/bench.classpath" ]; then
    if ! command -v mvn >/dev/null 2>&1; then
      if $mac; then missing+=("Maven: brew install maven"); else missing+=("Maven: sudo apt install maven (or sudo dnf install maven)"); fi
    fi
  fi
  if ! $own_native; then
    [ -x "$native" ] || missing+=("TRIPATHA_NATIVE=$TRIPATHA_NATIVE: not an executable")
  elif $build || [ ! -x "$native" ]; then
    if [ -z "$native_image" ]; then
      missing+=("GraalVM's native-image, to build Tripatha's native executable: set JAVA_HOME to GraalVM for JDK 25 (https://www.graalvm.org/downloads/)")
    fi
    if ! $mac && [ ! -f /usr/include/zlib.h ]; then
      missing+=("a C compiler and zlib's headers, for native-image: sudo apt install build-essential zlib1g-dev (or sudo dnf install gcc glibc-devel zlib-devel)")
    fi
  fi
  if [ ! -f "$work/watdiv-sf$scale/ready" ] && [ ! -x "$cache/watdiv-v06/watdiv/bin/Release/watdiv" ]; then
    if ! command -v "${CXX:-c++}" >/dev/null 2>&1; then
      if $mac; then missing+=("a C++ compiler, for WatDiv: xcode-select --install"); else missing+=("a C++ compiler, for WatDiv: sudo apt install build-essential (or sudo dnf install gcc-c++)"); fi
    fi
    local boost found=false d
    boost="$(boost_prefix)"
    for d in ${boost:+"$boost/include"} /usr/include /usr/local/include; do
      if [ -f "$d/boost/date_time/posix_time/posix_time.hpp" ]; then
        found=true
      fi
    done
    if ! $found; then
      if $mac; then missing+=("Boost, for WatDiv: brew install boost"); else missing+=("Boost, for WatDiv: sudo apt install libboost-date-time-dev (or sudo dnf install boost-devel)"); fi
    fi
    if [ ! -f /usr/share/dict/words ]; then
      missing+=("the word list /usr/share/dict/words, for WatDiv: sudo apt install wamerican (or sudo dnf install words)")
    fi
  fi
  if has qlever; then
    local t
    for t in qlever-index qlever-server; do
      if ! qlever_tool "$t" >/dev/null 2>&1; then
        if $mac; then
          missing+=("QLever's $t: brew tap qlever-dev/qlever && brew trust qlever-dev/qlever && brew install qlever (or leave QLever out: --engines tripatha,oxigraph)")
        else
          missing+=("QLever's $t: its apt repository, see tripatha.loader/README.md (or leave QLever out: --engines tripatha,oxigraph)")
        fi
      fi
    done
  fi
  if has fuseki; then
    if ! fuseki_jar >/dev/null 2>&1; then
      if $mac; then
        missing+=("Apache Jena Fuseki: brew install fuseki (or set FUSEKI_JAR, or omit fuseki from --engines)")
      else
        missing+=("Apache Jena Fuseki: download apache-jena-fuseki and set FUSEKI_JAR=.../fuseki-server.jar (or omit fuseki from --engines)")
      fi
    fi
  fi
  if has virtuoso; then
    local vt
    for vt in virtuoso-t isql; do
      if ! virtuoso_tool "$vt" >/dev/null 2>&1; then
        if $mac; then
          missing+=("Virtuoso's $vt: brew install virtuoso (or set VIRTUOSO_BIN, or omit virtuoso from --engines)")
        else
          missing+=("Virtuoso's $vt: install virtuoso-opensource (or set VIRTUOSO_BIN, or omit virtuoso from --engines)")
        fi
      fi
    done
  fi
  local t
  for t in curl gzip awk; do
    if ! command -v "$t" >/dev/null 2>&1; then
      missing+=("$t")
    fi
  done
  if ! command -v sha256sum >/dev/null 2>&1 && ! command -v shasum >/dev/null 2>&1; then
    missing+=("sha256sum or shasum")
  fi
  if [ ${#missing[@]} -gt 0 ]; then
    echo "Missing (tripatha.loader/README.md has the details):" >&2
    for t in "${missing[@]}"; do
      echo "  - $t" >&2
    done
    exit 2
  fi
}
preflight
if $check_only; then
  echo "Everything compare.sh needs is installed."
  exit 0
fi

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

# ---- the programs of this repository ----

modules_built=false
if $build || [ ! -f "$HERE/target/bench.classpath" ]; then
  # bench.sh builds the modules and the benchmark classes; --help then only prints its usage.
  "$HERE/bench.sh" --build --help > /dev/null
  modules_built=true
fi
if $own_native && { $build || [ ! -x "$native" ]; }; then
  if [ "${TRIPATHA_PGO:-true}" != false ] && "$native_image" --version 2>/dev/null | grep -q "Oracle GraalVM"; then
    echo "Building the endpoint's profile-guided native executable (about 5 minutes)..." >&2
    # The script's training needs this tree's benchmark classes: built just now, or by the script.
    skip=()
    if $modules_built; then skip=(--skip-modules); fi
    "$ROOT/tripatha.standalone/build-optimized.sh" ${skip[@]+"${skip[@]}"} > "$work/logs/native-build.log" 2>&1 ||
      { echo "the native build failed: see $work/logs/native-build.log" >&2; exit 1; }
  else
    echo "Building the endpoint's native executable (a few minutes)..." >&2
    rm -f "$ROOT/tripatha.standalone/target/tripatha.build"
    (cd "$ROOT" && mvn -B -q -Pnative -pl tripatha.standalone -am package -DskipTests -DskipITs) > "$work/logs/native-build.log" 2>&1 ||
      { echo "the native build failed: see $work/logs/native-build.log" >&2; exit 1; }
  fi
fi
bench_cp="$HERE/target/test-classes:$HERE/target/classes:$(cat "$HERE/target/bench.classpath")"

# ---- WatDiv's data and queries ----

dir="$work/watdiv-sf$scale"
data="$dir/data.nt.gz"
if [ ! -f "$dir/ready" ]; then
  watdiv="$(watdiv_binary)"
  tree="$cache/watdiv-v06/watdiv"
  echo "Generating WatDiv's data at scale factor $scale, and $per_template queries per template..." >&2
  # New data makes every engine's store stale.
  rm -rf "$dir"
  mkdir -p "$dir/gen/run" "$dir/queries"
  # WatDiv reads its name lists from ../../files and keeps its model in saved.txt, for the queries.
  ln -s "$tree/files" "$dir/files"
  (cd "$dir/gen/run" && "$watdiv" -d "$tree/model/wsdbm-data-model.txt" "$scale" 2> ../data.log | gzip -1 > "$data.part")
  mv "$data.part" "$data"
  for t in $WATDIV_TEMPLATES; do
    (cd "$dir/gen/run" && "$watdiv" -q "$tree/model/wsdbm-data-model.txt" "$tree/testsuite/$t.txt" "$per_template" 1 \
      2>> ../queries.log) |
      awk -v dir="$dir/queries" -v t="$t" 'BEGIN { RS = "" } { f = sprintf("%s/%s-%02d.rq", dir, t, NR); print > f; close(f) }'
  done
  generated=$(ls "$dir/queries" | wc -l | tr -d ' ')
  if [ "$generated" -ne $(( per_template * 20 )) ]; then
    echo "WatDiv wrote $generated queries, not $(( per_template * 20 )): see $dir/gen" >&2
    exit 1
  fi
  gzip -dc "$data" | wc -l | tr -d ' ' > "$dir/statements"
  sha256_of "$data" > "$dir/data.sha256"
  date -u +%Y-%m-%d > "$dir/generated"
  touch "$dir/ready"
fi

# ---- the engines' stores ----

store="$dir/tripatha"
prefix=watdiv_
if has tripatha; then
  data_id="$(cat "$dir/data.sha256")"
  if [ "${TRIPATHA_LOAD:-native}" = "jvm" ]; then
    echo "Loading Tripatha's store (JVM RdfFileLoad)..." >&2
    start=$(date +%s)
    "$java_bin" --sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED "-Xmx${TRIPATHA_HEAP:-6g}" \
      -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$bench_cp" org.tripatha.loader.bench.RdfFileLoad \
      --rocksdb-path "$store" --file "$data" --id "$data_id" --table-prefix "$prefix" > "$dir/tripatha-load.log" 2>&1 ||
      { echo "Tripatha's load failed: see $dir/tripatha-load.log" >&2; exit 1; }
    if grep -q "Loaded" "$dir/tripatha-load.log"; then
      echo $(( $(date +%s) - start )) > "$dir/tripatha-load-seconds"
    fi
  elif [ ! -f "$dir/tripatha-loaded-id" ] || [ "$(cat "$dir/tripatha-loaded-id")" != "$data_id" ] || [ ! -d "$store" ]; then
    echo "Loading Tripatha's store (native bulk-load)..." >&2
    rm -rf "$store"
    heap="${TRIPATHA_HEAP:-6g}"
    min_heap="${TRIPATHA_MIN_HEAP-$heap}"
    load_args=(--file "$data" --rocksdb-path "$store" --table-prefix "$prefix" --entity-index)
    if [ -n "${TRIPATHA_TEMP_DIR:-}" ]; then load_args+=(--temp-dir "$TRIPATHA_TEMP_DIR"); fi
    if [ -n "${TRIPATHA_BUCKETS:-}" ]; then load_args+=(--buckets "$TRIPATHA_BUCKETS"); fi
    start=$(date +%s)
    "$native" "-Xmx$heap" ${min_heap:+"-Xms$min_heap"} bulk-load "${load_args[@]}" > "$dir/tripatha-load.log" 2>&1 ||
      { echo "Tripatha's load failed: see $dir/tripatha-load.log" >&2; exit 1; }
    echo $(( $(date +%s) - start )) > "$dir/tripatha-load-seconds"
    printf '%s\n' "$data_id" > "$dir/tripatha-loaded-id"
  fi
fi

qdir="$dir/qlever"
if has qlever && [ ! -f "$qdir/ready" ]; then
  echo "Building QLever's index..." >&2
  rm -rf "$qdir"
  mkdir -p "$qdir"
  printf '{ "ascii-prefixes-only": false, "num-triples-per-batch": 1000000 }\n' > "$qdir/settings.json"
  start=$(date +%s)
  # -f - reads stdin (without -f, 0.6.0 fails an assertion).
  (cd "$qdir" && gzip -dc "$data" | "$qindex" -i index -F nt -f - -p true -s settings.json > index.log 2>&1) ||
    { echo "QLever's index build failed: see $qdir/index.log" >&2; exit 1; }
  echo $(( $(date +%s) - start )) > "$qdir/load-seconds"
  touch "$qdir/ready"
fi

odir="$dir/oxigraph"
if has oxigraph && [ ! -f "$odir/ready" ]; then
  echo "Loading Oxigraph..." >&2
  rm -rf "$odir"
  mkdir -p "$odir"
  start=$(date +%s)
  gzip -dc "$data" | "$oxigraph" load --location "$odir/store" --format nt > "$odir/load.log" 2>&1
  "$oxigraph" optimize --location "$odir/store" >> "$odir/load.log" 2>&1
  echo $(( $(date +%s) - start )) > "$odir/load-seconds"
  touch "$odir/ready"
fi

fdir="$dir/fuseki"
if has fuseki && [ ! -f "$fdir/ready" ]; then
  echo "Loading Apache Jena Fuseki (TDB2 parallel + stats.opt)..." >&2
  rm -rf "$fdir"
  mkdir -p "$fdir"
  fheap="${FUSEKI_HEAP:-6g}"
  start=$(date +%s)
  "$java_bin" "-Xms$fheap" "-Xmx$fheap" -cp "$fjar" tdb2.tdbloader --loader=parallel --loc="$fdir/store" "$data" > "$fdir/load.log" 2>&1 ||
    { echo "Fuseki TDB2 load failed: see $fdir/load.log" >&2; exit 1; }
  if [ -d "$fdir/store/Data-0001" ]; then
    "$java_bin" -Xms2g -Xmx2g -cp "$fjar" tdb2.tdbstats --loc="$fdir/store" > "$fdir/store/Data-0001/stats.opt.tmp" 2>> "$fdir/load.log" &&
      mv "$fdir/store/Data-0001/stats.opt.tmp" "$fdir/store/Data-0001/stats.opt"
  fi
  echo $(( $(date +%s) - start )) > "$fdir/load-seconds"
  touch "$fdir/ready"
fi

vdir="$dir/virtuoso"
vgraph="http://tripatha.org/bench/default"
write_virtuoso_ini() { # DIR DATA_DIR HTTP_PORT SQL_PORT TIMEOUT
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
  start=$(date +%s)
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
  echo $(( $(date +%s) - start )) > "$vdir/load-seconds"
  touch "$vdir/ready"
fi

# ---- the engines, one at a time ----

clone="$work/tripatha-store"
pid=""
cleanup() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$clone"
}
trap cleanup EXIT

for port in $PORT_TRIPATHA $PORT_QLEVER $PORT_OXIGRAPH $PORT_FUSEKI $PORT_VIRTUOSO; do
  if curl -s -o /dev/null "http://127.0.0.1:$port/"; then
    echo "port $port is already in use" >&2
    exit 1
  fi
done

wait_ready() { # NAME URL
  local i
  for i in $(seq 1 180); do
    if curl -sf -o /dev/null -X POST -H 'Content-Type: application/sparql-query' -H 'Accept: text/tab-separated-values, */*;q=0.1' \
        --data-binary 'SELECT ?x WHERE { BIND(1 AS ?x) }' "$2"; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "$1 stopped: see $work/logs/$1.log" >&2
      exit 1
    fi
    sleep 1
  done
  echo "$1 didn't answer within 180 s: see $work/logs/$1.log" >&2
  exit 1
}

stop() {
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
results="$work/runs/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$results"

measure() { # NAME URL [CLEAR-URL]: the engine's server is the only one running
  wait_ready "$1" "$2"
  echo "Measuring $1..." >&2
  "$java_bin" -cp "$bench_cp" org.tripatha.loader.bench.CompareBench --queries "$dir/queries" --endpoint "$1=$2" \
    ${3:+--clear "$3"} "${suite_args[@]}" --raw "$results/$1.tsv" > "$work/logs/measure-$1.log" 2>&1 ||
    { echo "measuring $1 failed: see $work/logs/measure-$1.log" >&2; exit 1; }
  stop "$1"
}

info=(--info "WatDiv v0.6 (G. Aluç, O. Hartig, M. T. Özsu and K. Daudjee, Diversified stress testing of RDF data management \
systems, ISWC 2014), scale factor $scale: $(cat "$dir/statements") statements generated on $(cat "$dir/generated"), and \
$per_template queries from each of its 20 basic templates.")
reports=()

if has tripatha; then
  # Tripatha. A clone shares the store's blocks until something writes (APFS, or a reflink elsewhere).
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
    "--tripatha.sparql.query-timeout=${timeout}s" ${textra[@]+"${textra[@]}"} > "$work/logs/tripatha.log" 2>&1 &
  pid=$!
  measure tripatha "http://127.0.0.1:$PORT_TRIPATHA/sparql"
  rm -rf "$clone"
  reports+=(--result "$results/tripatha.tsv")
  # build-optimized.sh describes its build, with the executable's SHA-256: another build since then isn't that one.
  marker="$ROOT/tripatha.standalone/target/tripatha.build"
  if $own_native && [ -f "$marker" ] && [ "$(cut -d' ' -f1 "$marker")" = "$(sha256_of "$native")" ]; then
    built="the native executable of tripatha.standalone, $(cut -d' ' -f2- "$marker")"
  elif $own_native; then
    built="the native executable of tripatha.standalone (mvn -Pnative), $(if [ -n "$native_image" ]; then "$native_image" --version 2>/dev/null | sed -n 2p; else echo "native-image"; fi)"
  else
    built="$native (TRIPATHA_NATIVE)"
  fi
  info+=(--info "Tripatha $(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo "(no git)"): $built, \
-Xmx$heap${min_heap:+ -Xms$min_heap}${TRIPATHA_ARGS:+ $TRIPATHA_ARGS}, over a clone of its store with the entity index, loaded in $(cat "$dir/tripatha-load-seconds" 2>/dev/null || echo "?") s \
($(gigabytes "$store") on disk, counters and index included).")
fi

if has qlever; then
  qmemory="${QLEVER_MEMORY:-6G}"
  qextra=()
  read -r -a qextra <<< "${QLEVER_SERVER_ARGS:-}"
  (cd "$qdir" && exec "$qserver" -i index -p $PORT_QLEVER -m "$qmemory" -s "${timeout}s" ${qextra[@]+"${qextra[@]}"}) \
    > "$work/logs/qlever.log" 2>&1 &
  pid=$!
  measure qlever "http://127.0.0.1:$PORT_QLEVER/" "http://127.0.0.1:$PORT_QLEVER/?cmd=clear-cache"
  reports+=(--result "$results/qlever.tsv")
  info+=(--info "QLever $("$qserver" --version 2>&1 | head -1 | awk '{ print $NF }'): qlever-server -m $qmemory${QLEVER_SERVER_ARGS:+ $QLEVER_SERVER_ARGS}, \
its result cache emptied before every run; index built in $(cat "$qdir/load-seconds") s ($(gigabytes "$qdir") on disk).")
fi

if has oxigraph; then
  "$oxigraph" serve-read-only --location "$odir/store" --bind "127.0.0.1:$PORT_OXIGRAPH" --union-default-graph \
    --timeout-s "$timeout" > "$work/logs/oxigraph.log" 2>&1 &
  pid=$!
  measure oxigraph "http://127.0.0.1:$PORT_OXIGRAPH/query"
  reports+=(--result "$results/oxigraph.tsv")
  info+=(--info "Oxigraph $OXIGRAPH_VERSION: serve-read-only --union-default-graph; loaded and optimized in \
$(cat "$odir/load-seconds") s ($(gigabytes "$odir/store") on disk).")
fi

if has fuseki; then
  fheap="${FUSEKI_HEAP:-6g}"
  fver="$("$java_bin" -jar "$fjar" --version 2>&1 | head -1 | awk '{ print $NF }')"
  FUSEKI_BASE="$fdir/run" "$java_bin" "-Xmx$fheap" "-Xms$fheap" -jar "$fjar" --tdb2 --loc="$fdir/store" \
    --port "$PORT_FUSEKI" --localhost --timeout="$((timeout * 1000))" /ds > "$work/logs/fuseki.log" 2>&1 &
  pid=$!
  measure fuseki "http://127.0.0.1:$PORT_FUSEKI/ds/query"
  reports+=(--result "$results/fuseki.tsv")
  info+=(--info "Apache Jena Fuseki $fver (TDB2 + stats.opt): -Xmx$fheap -Xms$fheap; loaded in \
$(cat "$fdir/load-seconds") s ($(gigabytes "$fdir/store") on disk).")
fi

if has virtuoso; then
  vmem="${VIRTUOSO_MEMORY_GB:-6}"
  write_virtuoso_ini "$vdir" "$dir" "$PORT_VIRTUOSO" "$PORT_VIRTUOSO_SQL" "$timeout"
  "$vbin" +configfile "$vdir/virtuoso.ini" +foreground > "$work/logs/virtuoso.log" 2>&1 &
  pid=$!
  vver="$("$vbin" "-?" 2>&1 | awk '/Version/ { print $2; exit }' || true)"
  measure virtuoso "http://127.0.0.1:$PORT_VIRTUOSO/sparql?default-graph-uri=http%3A%2F%2Ftripatha.org%2Fbench%2Fdefault"
  reports+=(--result "$results/virtuoso.tsv")
  info+=(--info "OpenLink Virtuoso ${vver:-7}: ${vmem}G buffer pool; loaded in \
$(cat "$vdir/load-seconds") s ($(gigabytes "$vdir") on disk).")
fi

cd "$HERE"
"$java_bin" -cp "$bench_cp" org.tripatha.loader.bench.CompareBench "${reports[@]}" "${info[@]}" \
  --info "Each engine's results: $results." --out "$out"
