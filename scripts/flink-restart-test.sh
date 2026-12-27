#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Tests that a streaming run loses no rows and writes none twice, on a real Flink cluster that this script starts:
#   1. a planned restart: stop with a savepoint, add a file, start again from the savepoint
#   2. a crash: kill -9 the TaskManager shortly after a new file arrives, start a new one, let Flink recover
# It also shows what a restart WITHOUT the savepoint does (it reads every file again).
#
# usage: scripts/flink-restart-test.sh /path/to/flink-2.4.0 [path/to/ktra.jar]
# Needs Java 17 or 21 (JAVA_HOME or java on the path), python3 and curl. Uses ports 8081 and 8083 on this machine.
set -euo pipefail

FLINK_HOME="${1:?usage: $0 /path/to/flink-2.4.0 [ktra.jar]}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KTRA_JAR="${2:-$ROOT/ktra-cli/target/ktra.jar}"
[ -x "$FLINK_HOME/bin/start-cluster.sh" ] || { echo "No Flink in $FLINK_HOME" >&2; exit 2; }
[ -f "$KTRA_JAR" ] || { echo "Build first: mvn -DskipTests package ($KTRA_JAR is missing)" >&2; exit 2; }

WORK="$(mktemp -d)"
GATEWAY="http://127.0.0.1:8083"
IN="$WORK/in"; OUT="$WORK/out"
FAILED=0

# A copy of the configuration with checkpoints, savepoints and restarts switched on. The Flink install is not changed.
cp -R "$FLINK_HOME/conf" "$WORK/conf"
cat >> "$WORK/conf/config.yaml" <<CONF

execution.checkpointing.savepoint-dir: file://$WORK/state/savepoints
execution.checkpointing.dir: file://$WORK/state/checkpoints
restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 5
restart-strategy.fixed-delay.delay: 2 s
CONF
export FLINK_CONF_DIR="$WORK/conf"

cleanup() {
  "$FLINK_HOME/bin/sql-gateway.sh" stop >/dev/null 2>&1 || true
  "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
  pkill -f TaskManagerRunner >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

ktra() { java -jar "$KTRA_JAR" "$@"; }

start_job() { # extra options; prints the job id
  ktra run "$ROOT/examples/stream/stream.ktr" -P INPUT_DIR="$IN" -P OUTPUT_DIR="$OUT" --target flink --mode streaming \
    --gateway "$GATEWAY" --monitor-interval "2 s" --checkpoint-interval "4 s" --rollover-interval "4 s" "$@" 2>&1 \
    | grep -oE "job [0-9a-f]{32}" | head -1 | awk '{print $2}'
}
rows() { cat "$OUT"/part-* 2>/dev/null | grep -v '^$' | wc -l | tr -d ' '; }
distinct() { cat "$OUT"/part-* 2>/dev/null | grep -v '^$' | sort -u | wc -l | tr -d ' '; }
expect() { # name, expected rows, expected distinct rows
  local n="$1" want="$2" got; got="$(rows)/$(distinct)"
  if [ "$got" = "$want/$want" ]; then echo "PASS  $n: $want rows, each once"; else echo "FAIL  $n: expected $want rows each once, got rows/distinct = $got"; FAILED=1; fi
}
fresh() { rm -rf "$IN" "$OUT" "$WORK/state"; mkdir -p "$IN"; }
file1() { printf 'id,kind,amount\n1,A,5\n2,B,15\n3,C,7.5\n4,A,100\n5,Z,20\n' > "$IN/file1.csv"; }
file2() { printf 'id,kind,amount\n6,B,50\n7,B,1\n8,Q,11\n' > "$IN/file2.csv"; }

echo "Starting Flink in $FLINK_HOME (configuration copy in $WORK/conf)"
"$FLINK_HOME/bin/start-cluster.sh" >/dev/null; sleep 5
"$FLINK_HOME/bin/sql-gateway.sh" start -Dsql-gateway.endpoint.rest.address=127.0.0.1 >/dev/null; sleep 8

# 1. Planned restart from a savepoint
fresh; file1
J1="$(start_job)"; [ -n "$J1" ] || { echo "FAIL  the job did not start"; exit 1; }
sleep 20
SP="$(ktra stop "$J1" --gateway "$GATEWAY" --savepoint true 2>&1 | grep -oE "file:[^ ]+" | head -1)"
[ -n "$SP" ] || { echo "FAIL  no savepoint was made"; exit 1; }
sleep 3; file2
J2="$(start_job --from-savepoint "$SP")"; sleep 25
expect "restart from a savepoint" 5 5
ktra stop "$J2" --gateway "$GATEWAY" >/dev/null 2>&1 || true; sleep 3

# What a restart without the savepoint does, for contrast: it reads every file again.
J3="$(start_job)"; sleep 22
echo "INFO  restart WITHOUT the savepoint: $(rows) rows, $(distinct) different (the extra rows are duplicates)"
ktra stop "$J3" --gateway "$GATEWAY" >/dev/null 2>&1 || true; sleep 3

# 2. Crash of the TaskManager
fresh; file1
J4="$(start_job)"; sleep 18
file2; sleep 3
pkill -9 -f TaskManagerRunner || true; sleep 3
"$FLINK_HOME/bin/taskmanager.sh" start >/dev/null; sleep 30
expect "recovery after a TaskManager crash" 5 5
RESTORED="$(curl -s "http://127.0.0.1:8081/jobs/$J4/checkpoints" | python3 -c "import json,sys; print(json.load(sys.stdin)['counts']['restored'])")"
if [ "$RESTORED" -ge 1 ]; then echo "PASS  Flink restored the job from a checkpoint $RESTORED time(s)"; else echo "FAIL  the crash did not make Flink restore the job, so the test proved nothing"; FAILED=1; fi
ktra stop "$J4" --gateway "$GATEWAY" >/dev/null 2>&1 || true

exit $FAILED
