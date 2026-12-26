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
# Runs the tripatha.standalone executable jar on the JVM with G1GC tuned for high-concurrency
# (32+ concurrent HTTP clients) workloads on macOS and Linux.
#
#   TRIPATHA_HEAP=6g tripatha.standalone/run-g1gc.sh --tripatha.rocksdb.path=/var/lib/tripatha [ARGS...]
#
# Environment variables:
#   TRIPATHA_HEAP      Fixed heap size for -Xms and -Xmx (default: 6g)
#   TRIPATHA_MAX_PAUSE Target G1GC max pause in ms (default: 100)
#   TRIPATHA_JAR       Path to tripatha-<version>.jar (default: auto-detected in target/)
#   JAVA_HOME          JDK 25 installation (falls back to `java` on PATH)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
  awk 'NR > 16 && /^set -euo/ { exit } NR > 16 { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
  exit 0
fi

heap="${TRIPATHA_HEAP:-6g}"
max_pause="${TRIPATHA_MAX_PAUSE:-100}"

if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
  java_bin="$JAVA_HOME/bin/java"
elif command -v java >/dev/null 2>&1; then
  java_bin="$(command -v java)"
else
  echo "java not found: install JDK 25 or set JAVA_HOME" >&2
  exit 2
fi

jar="${TRIPATHA_JAR:-}"
if [ -z "$jar" ]; then
  for candidate in "$HERE"/target/tripatha-*.jar; do
    case "$candidate" in
      *"-lib.jar"|*"-sources.jar"|*"-javadoc.jar"|*"*.jar") continue ;;
    esac
    if [ -f "$candidate" ]; then
      jar="$candidate"
      break
    fi
  done
fi

if [ -z "$jar" ] || [ ! -f "$jar" ]; then
  echo "tripatha.standalone executable jar not found in $HERE/target." >&2
  echo "Build it first with: mvn -pl tripatha.standalone -am package -DskipTests -DskipITs" >&2
  exit 2
fi

exec "$java_bin" \
  "-Xms$heap" "-Xmx$heap" \
  -XX:+UseG1GC \
  "-XX:MaxGCPauseMillis=$max_pause" \
  --enable-native-access=ALL-UNNAMED \
  -jar "$jar" \
  --tripatha.backend=rocksdb \
  "$@"
