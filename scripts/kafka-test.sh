#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs examples/kafka on a real Flink cluster and a real Kafka broker, and checks:
#   1. messages that were already on the topic, and keys, are read and sent on (the sub-transformation upper-cases them)
#   2. a message without a key, and messages added while the job runs, arrive (no key stays no key)
#   3. stop with a savepoint, add messages, start again from the savepoint: nothing lost, nothing sent twice
#   4. the metadata fields written to the file (topic, partition, offset, timestamp) equal what Kafka says
#   5. a Group By with a 10-second window on the Kafka timestamp (examples/kafka/kafka_window.ktr) counts per key
#      and window exactly as the timestamps Kafka reports give
#   6. a batch run (examples/kafka/kafka_batch.ktr, --mode batch) sends the rows of a file to a topic and ends
#
# usage: scripts/kafka-test.sh /path/to/flink-2.4.0 [path/to/ktra.jar]
# Needs Docker (a Kafka broker runs in a container named ktra-kafka-test on 127.0.0.1:9092), Java 17 or 21, python3 and
# curl. Flink's Kafka connector is downloaded from Maven Central and its checksum is checked. The Flink install is not
# changed. If "docker pull" fails because of a credential helper, set DOCKER_CONFIG to a config without credsStore.
set -euo pipefail

FLINK_HOME="${1:?usage: $0 /path/to/flink-2.4.0 [ktra.jar]}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KTRA_JAR="${2:-$ROOT/ktra-cli/target/ktra.jar}"
CONNECTOR_VERSION="4.0.1-2.0"
CONNECTOR_URL="https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/$CONNECTOR_VERSION/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar"
IMAGE="${KAFKA_IMAGE:-apache/kafka:3.9.1}"
BROKER="ktra-kafka-test"
[ -x "$FLINK_HOME/bin/start-cluster.sh" ] || { echo "No Flink in $FLINK_HOME" >&2; exit 2; }
[ -f "$KTRA_JAR" ] || { echo "Build first: mvn -DskipTests package ($KTRA_JAR is missing)" >&2; exit 2; }
docker info >/dev/null 2>&1 || { echo "Docker is not running" >&2; exit 2; }
if lsof -nP -iTCP:9092 -sTCP:LISTEN >/dev/null 2>&1; then echo "Port 9092 is in use. Stop what uses it first." >&2; exit 2; fi

WORK="$(mktemp -d)"
GATEWAY="http://127.0.0.1:8083"
OUT="$WORK/out"
KAFKA=/opt/kafka/bin
FAILED=0

# Configuration and library copies, so that the Flink install is not changed.
cp -R "$FLINK_HOME/conf" "$WORK/conf"
cp -R "$FLINK_HOME/lib" "$WORK/lib"
curl -s -L -o "$WORK/lib/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar" "$CONNECTOR_URL"
WANT="$(curl -s -L "$CONNECTOR_URL.sha1")"
GOT="$(shasum -a 1 "$WORK/lib/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar" | awk '{print $1}')"
[ "$WANT" = "$GOT" ] || { echo "The connector download does not match its checksum" >&2; exit 2; }
cat >> "$WORK/conf/config.yaml" <<CONF

execution.checkpointing.savepoint-dir: file://$WORK/state/savepoints
execution.checkpointing.dir: file://$WORK/state/checkpoints
restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 5
restart-strategy.fixed-delay.delay: 2 s
CONF
export FLINK_CONF_DIR="$WORK/conf" FLINK_LIB_DIR="$WORK/lib"

cleanup() {
  "$FLINK_HOME/bin/sql-gateway.sh" stop >/dev/null 2>&1 || true
  "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
  pkill -f TaskManagerRunner >/dev/null 2>&1 || true
  docker rm -f "$BROKER" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

ktra() { java -jar "$KTRA_JAR" "$@"; }
produce() { docker exec -i "$BROKER" $KAFKA/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ktra_in "$@" >/dev/null 2>&1; }
end_offset() { docker exec "$BROKER" $KAFKA/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null | tail -1 | awk -F: '{print $3}'; }
out_topic() { docker exec "$BROKER" $KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ktra_out \
  --from-beginning --max-messages "$1" --property print.key=true --timeout-ms 15000 2>/dev/null | grep -v '^$'; }
check() { # name, expected, actual
  if [ "$2" = "$3" ]; then echo "PASS  $1"; else echo "FAIL  $1"; echo "  expected: $2" | head -20; echo "  actual:   $3" | head -20; FAILED=1; fi
}
start_job() {
  ktra run "$ROOT/examples/kafka/kafka.ktr" -P OUTPUT_DIR="$OUT" --target flink --mode streaming --gateway "$GATEWAY" \
    --rollover-interval "4 s" --checkpoint-interval "4 s" "$@" 2>&1 | grep -oE "job [0-9a-f]{32}" | head -1 | awk '{print $2}'
}

echo "Starting Kafka ($IMAGE) and Flink"
docker run -d --name "$BROKER" -p 127.0.0.1:9092:9092 "$IMAGE" >/dev/null
sleep 15
for t in ktra_in ktra_out; do docker exec "$BROKER" $KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --partitions 1 >/dev/null 2>&1; done
printf 'k1:alpha\nk2:beta\nk3:Mixed Case msg\n' | produce --property parse.key=true --property key.separator=:
"$FLINK_HOME/bin/start-cluster.sh" >/dev/null; sleep 5
"$FLINK_HOME/bin/sql-gateway.sh" start -Dsql-gateway.endpoint.rest.address=127.0.0.1 >/dev/null; sleep 8

J1="$(start_job)"; [ -n "$J1" ] || { echo "FAIL  the job did not start"; exit 1; }
sleep 20
check "messages already on the topic are read, upper-cased and keep their keys" \
  "$(printf 'k1\tALPHA\nk2\tBETA\nk3\tMIXED CASE MSG')" "$(out_topic 3)"

printf 'k4:delta\nk5:echo\n' | produce --property parse.key=true --property key.separator=:
printf 'no key here\n' | produce
sleep 14
check "messages added while the job runs arrive, and a message without a key stays without a key" \
  "$(printf 'k1\tALPHA\nk2\tBETA\nk3\tMIXED CASE MSG\nk4\tDELTA\nk5\tECHO\nnull\tNO KEY HERE')" "$(out_topic 6)"

# The file rows carry topic, partition, offset and the Kafka timestamp.
KAFKA_TS="$(docker exec "$BROKER" $KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ktra_in \
  --from-beginning --max-messages 6 --property print.timestamp=true --property print.offset=true --property print.key=true \
  --timeout-ms 15000 2>/dev/null | grep '^CreateTime' | awk -F'[:\t]' '{print $2}' | sort | tr '\n' ' ')"
FILE_TS="$(cat "$OUT"/part-* 2>/dev/null | grep -v '^$' | awk -F';' '{print $NF}' | sort | tr '\n' ' ')"
check "the Timestamp field equals the Kafka timestamp of each message" "$KAFKA_TS" "$FILE_TS"
FILE_ROWS="$(cat "$OUT"/part-* | grep -v '^$' | awk -F';' '{print $3";"$4";"$5}' | sort | tr '\n' ' ')"
check "Topic, Partition and Offset are written" "ktra_in;0;0 ktra_in;0;1 ktra_in;0;2 ktra_in;0;3 ktra_in;0;4 ktra_in;0;5 " "$FILE_ROWS"

SP="$(ktra stop "$J1" --gateway "$GATEWAY" --savepoint true 2>&1 | grep -oE "file:[^ ]+" | head -1)"
[ -n "$SP" ] || { echo "FAIL  no savepoint was made"; exit 1; }
printf 'k6:foxtrot\nk7:golf\n' | produce --property parse.key=true --property key.separator=:
J2="$(start_job --from-savepoint "$SP")"; sleep 22
check "after a restart from a savepoint: 8 messages, each once" "8" "$(end_offset ktra_out)"
check "after the restart the new messages are there" "$(printf 'k6\tFOXTROT\nk7\tGOLF')" "$(out_topic 8 | tail -2)"
ktra stop "$J2" --gateway "$GATEWAY" >/dev/null 2>&1 || true

# 5. Windows on the Kafka timestamp (CWDI-426): count per key and 10-second window, from all messages of this test.
# A last message, sent more than 10 seconds later, moves the watermark past every earlier window, so those are
# written; its own window stays open. The expected counts come from the timestamps Kafka reports.
WOUT="$WORK/window-out"
JW="$(ktra run "$ROOT/examples/kafka/kafka_window.ktr" -P OUTPUT_DIR="$WOUT" --target flink --mode streaming \
  --gateway "$GATEWAY" --rollover-interval "2 s" --checkpoint-interval "2 s" \
  --window "Count=10 s,time=Timestamp,delay=1 s" 2>&1 | grep -oE "job [0-9a-f]{32}" | head -1 | awk '{print $2}')"
[ -n "$JW" ] || { echo "FAIL  the window job did not start"; exit 1; }
sleep 15
printf 'closer:last\n' | produce --property parse.key=true --property key.separator=:
sleep 15
WANT="$(docker exec "$BROKER" $KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ktra_in \
  --from-beginning --property print.timestamp=true --property print.key=true --timeout-ms 15000 2>/dev/null \
  | grep '^CreateTime' | python3 -c '
import sys, collections, datetime
rows = [l.rstrip("\n").split("\t") for l in sys.stdin]
rows = [(int(r[0].split(":")[1]), "" if r[1] == "null" else r[1]) for r in rows]
rows = [r for r in rows if r[1] != "closer"]
# Kettle COUNT_ALL counts the rows whose subject (Key) is not null: a message without a key is a group of its own
# with a count of 0.
c = collections.Counter()
for ts, k in rows:
    c[(k, ts // 10000 * 10000)] += 0 if k == "" else 1
fmt = lambda ms: datetime.datetime.fromtimestamp(ms / 1000).strftime("%Y/%m/%d %H:%M:%S.000")
for (k, w), n in sorted(c.items()):
    print(f"{k};{fmt(w)};{fmt(w + 10000)};{n}")
' | sort)"
GOT="$(cat "$WOUT"/part-* 2>/dev/null | grep -v '^$' | sort)"
check "windows on the Kafka timestamp: one row per key and window, with the counts Kafka's timestamps give" "$WANT" "$GOT"
ktra stop "$JW" --gateway "$GATEWAY" >/dev/null 2>&1 || true

# 6. Kafka Producer in batch mode: the run ends by itself after the last row, and each row is a message.
docker exec "$BROKER" $KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ktra_batch_out \
  --partitions 1 --replication-factor 1 >/dev/null 2>&1 || true
if ktra run "$ROOT/examples/kafka/kafka_batch.ktr" -P INPUT_DIR="$ROOT/examples/kafka" --target flink --mode batch \
    --gateway "$GATEWAY" > "$WORK/batch.log" 2>&1; then BATCH=ended; else BATCH="failed: $(tail -3 "$WORK/batch.log")"; fi
check "a batch run that sends a file to Kafka ends by itself" "ended" "$BATCH"
GOT_BATCH="$(docker exec "$BROKER" $KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ktra_batch_out \
  --from-beginning --max-messages 3 --timeout-ms 20000 --property print.key=true --property key.separator='|' \
  2>/dev/null | sort)"
check "each row of the file is one message, with its key (no key stays no key)" \
  "$(printf 'b1|first\nb2|second\nnull|nokey' | sort)" "$GOT_BATCH"
exit $FAILED
