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
# Runs the official W3C w3c/rdf-tests RDF 1.1/1.2 and SPARQL 1.0/1.1/1.2 compliance suites
# against Tripatha (RocksDB) and compares SPARQL results against RDF4J's MemoryStore.
#
# Usage:
#   tripatha.loader/compliance.sh [--build] [--rdf-tests DIR] [--suite SUITE] [--only PREFIX] [--verbose] [--no-fail]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
CLASSPATH_FILE="$HERE/target/w3c-cp.txt"
DEFAULT_RDF_TESTS="/tmp/w3c-rdf-tests"
PINNED_W3C_SHA="d50a26826f57e04c356d5c30f47fc03125d2a370"

usage() {
  cat <<'EOF'
Usage: tripatha.loader/compliance.sh [options]

Runs the official W3C w3c/rdf-tests compliance suites on RocksDB:
  - RDF 1.1 & RDF 1.2 (W3cRdfComplianceRunner): 0 storage round-trip deltas vs Rio
  - SPARQL 1.0, 1.1 & 1.2 (W3cManifestRunner): 0 Tripatha-only failures vs RDF4J MemoryStore
    in default, active-transaction (--tx), and entity-index (--entity-index) modes

Options:
  --build             Compile modules and refresh the test classpath before running
  --rdf-tests DIR     Path to w3c/rdf-tests checkout (default: /tmp/w3c-rdf-tests;
                      cloned automatically at the pinned commit if absent)
  --suite SUITE       all (default), rdf, sparql, sparql-default, sparql-tx, sparql-entity
  --only PREFIX       Filter SPARQL manifests by prefix (e.g. sparql10-eval/open-world)
  --verbose           Print detailed failures and Tripatha wins over MemoryStore
  --no-fail           Report results without exiting non-zero on deltas
  -h, --help          Show this help
EOF
}

build=false
rdf_tests="$DEFAULT_RDF_TESTS"
suite="all"
only=""
verbose=false
fail_on_delta=true

while [ $# -gt 0 ]; do
  case "$1" in
    --build) build=true ;;
    --rdf-tests)
      if [ $# -lt 2 ]; then
        echo "missing value for --rdf-tests" >&2
        exit 2
      fi
      rdf_tests="$2"; shift ;;
    --rdf-tests=*) rdf_tests="${1#--rdf-tests=}" ;;
    --suite)
      if [ $# -lt 2 ]; then
        echo "missing value for --suite" >&2
        exit 2
      fi
      suite="$2"; shift ;;
    --suite=*) suite="${1#--suite=}" ;;
    --only)
      if [ $# -lt 2 ]; then
        echo "missing value for --only" >&2
        exit 2
      fi
      only="$2"; shift ;;
    --only=*) only="${1#--only=}" ;;
    --verbose) verbose=true ;;
    --no-fail) fail_on_delta=false ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

case "$suite" in
  all|rdf|sparql|sparql-default|sparql-tx|sparql-entity) ;;
  *) echo "invalid --suite: $suite" >&2; usage >&2; exit 2 ;;
esac

JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"

if [ ! -d "$rdf_tests" ]; then
  echo "Cloning pinned w3c/rdf-tests ($PINNED_W3C_SHA) into $rdf_tests..."
  mkdir -p "$rdf_tests"
  git -C "$rdf_tests" init -q
  git -C "$rdf_tests" remote add origin https://github.com/w3c/rdf-tests.git
  git -C "$rdf_tests" fetch --depth 1 origin "$PINNED_W3C_SHA"
  git -C "$rdf_tests" checkout -q --detach FETCH_HEAD
fi

if [ "$build" = true ] || [ ! -f "$CLASSPATH_FILE" ]; then
  (cd "$ROOT" && mvn -B -ntp -pl tripatha.loader -am test-compile dependency:build-classpath \
    -DincludeScope=test -Dmdep.outputFile=target/w3c-cp.txt -DskipTests -DskipITs)
fi

CP="$ROOT/tripatha.loader/target/test-classes:$ROOT/tripatha.loader/target/classes:$ROOT/tripatha.sail/target/classes:$ROOT/tripatha.store/target/classes:$ROOT/tripatha.api/target/classes:$ROOT/tripatha.rocksdb/target/classes:$(cat "$CLASSPATH_FILE")"

run_rdf() {
  local args=("--rdf-tests" "$rdf_tests")
  if [ "$fail_on_delta" = true ]; then
    args+=("--fail-on-store-delta")
  fi
  if [ "$verbose" = true ]; then
    args+=("--verbose")
  fi
  echo "=== W3C RDF 1.1 & 1.2 Compliance ==="
  "$JAVA_BIN" --enable-native-access=ALL-UNNAMED -cp "$CP" \
    org.tripatha.loader.bench.W3cRdfComplianceRunner "${args[@]}"
}

run_sparql() {
  local label="$1"
  shift
  local args=("--rdf-tests" "$rdf_tests" "--compare-memory")
  if [ "$fail_on_delta" = true ]; then
    args+=("--fail-on-delta")
  fi
  if [ "$verbose" = true ]; then
    args+=("--verbose")
  fi
  if [ -n "$only" ]; then
    args+=("--only" "$only")
  fi
  echo "=== W3C SPARQL 1.0, 1.1 & 1.2 Compliance ($label) ==="
  "$JAVA_BIN" --enable-native-access=ALL-UNNAMED -cp "$CP" \
    org.tripatha.loader.bench.W3cManifestRunner "${args[@]}" "$@"
}

case "$suite" in
  all)
    run_rdf
    run_sparql "default"
    run_sparql "active-tx" --tx
    run_sparql "entity-index" --entity-index
    ;;
  rdf)
    run_rdf
    ;;
  sparql)
    run_sparql "default"
    run_sparql "active-tx" --tx
    run_sparql "entity-index" --entity-index
    ;;
  sparql-default)
    run_sparql "default"
    ;;
  sparql-tx)
    run_sparql "active-tx" --tx
    ;;
  sparql-entity)
    run_sparql "entity-index" --entity-index
    ;;
esac
