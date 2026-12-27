#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs examples/formats on a real Flink cluster through the SQL Gateway with --flink-functions-jar, and checks:
#   1. the jar is added to the session and the job runs on the TaskManager with the function (it is not in lib)
#   2. every output equals what PDI 10.1 wrote (examples/formats/kettle)
#
# usage: scripts/flink-functions-test.sh /path/to/flink-2.4.0 [path/to/ktra.jar]
# Needs ports 8081 and 8083 free. Build first: mvn -DskipTests package. The Flink install is not changed.
set -euo pipefail

FLINK_HOME="${1:?usage: $0 /path/to/flink-2.4.0 [ktra.jar]}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KTRA_JAR="${2:-$ROOT/ktra-cli/target/ktra.jar}"
FUNCTIONS_JAR="$ROOT/ktra-flink-functions/target/ktra-flink-functions.jar"
[ -x "$FLINK_HOME/bin/start-cluster.sh" ] || { echo "No Flink in $FLINK_HOME" >&2; exit 2; }
[ -f "$KTRA_JAR" ] && [ -f "$FUNCTIONS_JAR" ] || { echo "Build first: mvn -DskipTests package" >&2; exit 2; }
for port in 8081 8083; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then echo "Port $port is in use" >&2; exit 2; fi
done

WORK="$(mktemp -d)"
GATEWAY="http://127.0.0.1:8083"
FAILED=0
cp -R "$FLINK_HOME/conf" "$WORK/conf"
mkdir -p "$WORK/log"
export FLINK_CONF_DIR="$WORK/conf" FLINK_LOG_DIR="$WORK/log"
cleanup() {
  "$FLINK_HOME/bin/sql-gateway.sh" stop >/dev/null 2>&1 || true
  "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
  pkill -f TaskManagerRunner >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

if ls "$FLINK_HOME/lib" | grep -q ktra-flink-functions; then
  echo "ktra-flink-functions is in $FLINK_HOME/lib, so this test would not show that the jar is shipped" >&2; exit 2
fi
"$FLINK_HOME/bin/start-cluster.sh" >/dev/null; sleep 5
"$FLINK_HOME/bin/sql-gateway.sh" start -Dsql-gateway.endpoint.rest.address=127.0.0.1 >/dev/null; sleep 8

OUT="$WORK/out"
java -jar "$KTRA_JAR" run "$ROOT/examples/formats/formats.ktr" --target flink --gateway "$GATEWAY" \
  -P INPUT_DIR="$ROOT/examples/formats" -P OUTPUT_DIR="$OUT" --flink-functions-jar "$FUNCTIONS_JAR" \
  > "$WORK/run.txt" 2>&1 || { echo "FAIL  the run failed"; cat "$WORK/run.txt"; exit 1; }
if java -jar "$KTRA_JAR" sql "$ROOT/examples/formats/formats.ktr" --dialect flink --flink-functions-jar "$FUNCTIONS_JAR" \
    2>/dev/null | grep -q 'ktra_format_number('; then
  echo "PASS  the statements use ktra_format_number, from the jar added to the session"
else
  echo "FAIL  the statements do not use the function"; FAILED=1
fi
for name in plain listed counts more; do
  want="$(tail -n +2 "$ROOT/examples/formats/kettle/$name.txt" | sort)"
  got="$(cat "$OUT/$name"/part-* 2>/dev/null | sort)"
  if [ "$want" = "$got" ]; then echo "PASS  $name equals Kettle's output"; else
    echo "FAIL  $name differs from Kettle's output"; diff <(echo "$want") <(echo "$got") | head -10; FAILED=1; fi
done
exit $FAILED
