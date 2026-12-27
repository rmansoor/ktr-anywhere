#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs examples/kafka on a real Flink cluster against a real Kafka broker that only accepts SASL_SSL logins, and checks:
#   1. a wrong password is refused by the broker (so the login is really checked)
#   2. SCRAM-SHA-512 over TLS, with a trust store and host name check, and exactly-once output: messages arrive
#   3. PLAIN over TLS with at-least-once output: messages arrive
#   4. after a TaskManager crash between checkpoints, the at-least-once job sends duplicates (so the test can tell),
#      and a read_committed reader sees each message of the exactly-once job once
#   5. no password shows in anything ktra prints
# The transformation is the example with Kafka options added, as a user would add them in Spoon. Passwords are
# variables in it; ktra gets them from --secret references (a file and an environment variable).
#
# usage: scripts/kafka-secure-test.sh /path/to/flink-2.4.0 [path/to/ktra.jar]
# Needs Docker, Java 17 or 21 (keytool), python3 and curl. Uses ports 9092-9094, 8081 and 8083. Flink's Kafka
# connector is downloaded from Maven Central and its checksum is checked. The Flink install is not changed.
set -euo pipefail

FLINK_HOME="${1:?usage: $0 /path/to/flink-2.4.0 [ktra.jar]}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KTRA_JAR="${2:-$ROOT/ktra-cli/target/ktra.jar}"
CONNECTOR_VERSION="4.0.1-2.0"
CONNECTOR_URL="https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/$CONNECTOR_VERSION/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar"
IMAGE="${KAFKA_IMAGE:-apache/kafka:3.9.1}"
BROKER="ktra-kafka-secure-test"
[ -x "$FLINK_HOME/bin/start-cluster.sh" ] || { echo "No Flink in $FLINK_HOME" >&2; exit 2; }
[ -f "$KTRA_JAR" ] || { echo "Build first: mvn -DskipTests package ($KTRA_JAR is missing)" >&2; exit 2; }
docker info >/dev/null 2>&1 || { echo "Docker is not running" >&2; exit 2; }
for port in 9092 9093 9094 8081 8083; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then echo "Port $port is in use. Stop what uses it first." >&2; exit 2; fi
done

WORK="$(mktemp -d)"
GATEWAY="http://127.0.0.1:8083"
KAFKA=/opt/kafka/bin
FAILED=0
# Passwords with quote characters, which must survive the SQL literal and the JAAS quoted string.
SCRAM_PASSWORD="sc\"ram'pw-$RANDOM"
PLAIN_PASSWORD="pl\"ain'pw-$RANDOM"
WRONG_PASSWORD="wrong-pw-$RANDOM"
TRUST_PASSWORD="trust-pw-$RANDOM"
STORE_PASSWORD="broker-store-$RANDOM"

cleanup() {
  "$FLINK_HOME/bin/sql-gateway.sh" stop >/dev/null 2>&1 || true
  "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
  pkill -f TaskManagerRunner >/dev/null 2>&1 || true
  docker rm -f "$BROKER" >/dev/null 2>&1 || true
  if [ "${KEEP_WORK:-}" = 1 ]; then echo "Work folder kept: $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT

check() { # name, expected, actual
  if [ "$2" = "$3" ]; then echo "PASS  $1"; else echo "FAIL  $1"; echo "  expected: $2" | head -20; echo "  actual:   $3" | head -20; FAILED=1; fi
}

# Certificates: a test CA, a broker certificate for localhost signed by it, and a trust store with the CA.
mkdir -p "$WORK/certs" "$WORK/secrets" "$WORK/broker-config"
(
  cd "$WORK/certs"
  keytool -genkeypair -alias ca -keystore ca.p12 -storetype PKCS12 -storepass "$STORE_PASSWORD" -keyalg RSA \
    -dname CN=ktra-test-ca -ext bc:c -validity 2 2>/dev/null
  keytool -exportcert -alias ca -keystore ca.p12 -storepass "$STORE_PASSWORD" -rfc -file ca.pem 2>/dev/null
  keytool -genkeypair -alias broker -keystore broker.p12 -storetype PKCS12 -storepass "$STORE_PASSWORD" -keyalg RSA \
    -dname CN=localhost -validity 2 2>/dev/null
  keytool -certreq -alias broker -keystore broker.p12 -storepass "$STORE_PASSWORD" 2>/dev/null \
    | keytool -gencert -alias ca -keystore ca.p12 -storepass "$STORE_PASSWORD" -ext SAN=dns:localhost,ip:127.0.0.1 \
      -rfc -validity 2 > broker.pem 2>/dev/null
  keytool -importcert -alias ca -file ca.pem -keystore broker.p12 -storepass "$STORE_PASSWORD" -noprompt 2>/dev/null
  keytool -importcert -alias broker -file broker.pem -keystore broker.p12 -storepass "$STORE_PASSWORD" 2>/dev/null
  keytool -importcert -alias ca -file ca.pem -keystore truststore.p12 -storetype PKCS12 -storepass "$TRUST_PASSWORD" \
    -noprompt 2>/dev/null
  chmod 644 broker.p12
)

# The broker: PLAINTEXT inside the container only (for the admin tools), SASL_SSL with PLAIN and SCRAM for clients.
# A JAAS quoted value, written in a .properties file, where a backslash must be doubled again.
jaas_quote() { python3 -c 'import sys; v = sys.argv[1].replace("\\", "\\\\").replace("\"", "\\\""); print(v.replace("\\", "\\\\"))' "$1"; }
cat > "$WORK/broker-config/server.properties" <<PROPS
node.id=1
process.roles=broker,controller
controller.quorum.voters=1@localhost:9094
listeners=PLAINTEXT://:9092,SASL_SSL://:9093,CONTROLLER://:9094
advertised.listeners=PLAINTEXT://localhost:9092,SASL_SSL://localhost:9093
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-512
listener.name.sasl_ssl.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_ktra-plain="$(jaas_quote "$PLAIN_PASSWORD")";
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
ssl.keystore.location=/mnt/certs/broker.p12
ssl.keystore.type=PKCS12
ssl.keystore.password=$STORE_PASSWORD
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs=/tmp/kraft-logs
PROPS

# Flink: copies of the configuration and libraries, with the Kafka connector and room for three jobs.
cp -R "$FLINK_HOME/conf" "$WORK/conf"
cp -R "$FLINK_HOME/lib" "$WORK/lib"
curl -s -L -o "$WORK/lib/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar" "$CONNECTOR_URL"
WANT="$(curl -s -L "$CONNECTOR_URL.sha1")"
GOT="$(shasum -a 1 "$WORK/lib/flink-sql-connector-kafka-$CONNECTOR_VERSION.jar" | awk '{print $1}')"
[ "$WANT" = "$GOT" ] || { echo "The connector download does not match its checksum" >&2; exit 2; }
cat >> "$WORK/conf/config.yaml" <<CONF

taskmanager.numberOfTaskSlots: 4
execution.checkpointing.dir: file://$WORK/state/checkpoints
restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 20
restart-strategy.fixed-delay.delay: 2 s
CONF
mkdir -p "$WORK/log"
export FLINK_CONF_DIR="$WORK/conf" FLINK_LIB_DIR="$WORK/lib" FLINK_LOG_DIR="$WORK/log"

# Transformations: the example with the Kafka options added to both Kafka steps.
make_ktr() { # file, consumer group, output topic, mechanism, login module, user
  python3 - "$ROOT/examples/kafka/kafka.ktr" "$1" "$2" "$3" "$4" "$5" "$6" <<'PY'
import sys, html
src, out, group, topic, mechanism, module, user = sys.argv[1:]
text = open(src).read()
def opts(consumer):
    o = [("security.protocol", "SASL_SSL"), ("sasl.mechanism", mechanism),
         ("sasl.jaas.config", f'{module} required username="{user}" password="${{KAFKA_PASSWORD}}";'),
         ("ssl.truststore.location", "${TRUSTSTORE}"), ("ssl.truststore.type", "PKCS12"),
         ("ssl.truststore.password", "${TRUSTSTORE_PASSWORD}")]
    if consumer:
        o += [("isolation.level", "read_committed"), ("auto.offset.reset", "earliest")]
    return "<advancedConfig>" + "".join(
        f'<option property="{k}" value="{html.escape(v, quote=True)}"/>' for k, v in o) + "</advancedConfig>"
# The consumer has one options block already (auto.offset.reset, security.protocol=PLAINTEXT): it is replaced, as
# Spoon would save it. The producer has none.
start = text.index("<advancedConfig>")
end = text.index("</advancedConfig>", start) + len("</advancedConfig>")
assert "<advancedConfig>" not in text[end:], "one options block expected"
text = text[:start] + opts(True) + text[end:]
marker = "<connectionType>DIRECT</connectionType>"
second = text.index(marker, text.index(marker) + 1) + len(marker)
text = text[:second] + opts(False) + text[second:]
text = text.replace("<topic>ktra_out</topic>", f"<topic>{topic}</topic>")
text = text.replace("<consumerGroup>ktra-example</consumerGroup>", f"<consumerGroup>{group}</consumerGroup>")
open(out, "w").write(text)
PY
  cp "$ROOT/examples/kafka/kafka_sub.ktr" "$(dirname "$1")/"
}
mkdir -p "$WORK/ktr"
make_ktr "$WORK/ktr/scram.ktr" eo-group out_eo SCRAM-SHA-512 org.apache.kafka.common.security.scram.ScramLoginModule ktra-scram
make_ktr "$WORK/ktr/plain.ktr" alo-group out_alo PLAIN org.apache.kafka.common.security.plain.PlainLoginModule ktra-plain
make_ktr "$WORK/ktr/wrong.ktr" bad-group out_bad SCRAM-SHA-512 org.apache.kafka.common.security.scram.ScramLoginModule ktra-scram
printf '%s' "$SCRAM_PASSWORD" > "$WORK/secrets/scram"
printf '%s' "$PLAIN_PASSWORD" > "$WORK/secrets/plain"
printf '%s' "$WRONG_PASSWORD" > "$WORK/secrets/wrong"
chmod 600 "$WORK/secrets/"*
export KTRA_TEST_TRUSTSTORE_PASSWORD="$TRUST_PASSWORD"

ktra() { java -jar "$KTRA_JAR" "$@"; }
start_job() { # ktr, password file, output dir, delivery
  ktra run "$1" -P BOOTSTRAP=localhost:9093 -P OUTPUT_DIR="$3" -P TRUSTSTORE="$WORK/certs/truststore.p12" \
    --target flink --mode streaming --gateway "$GATEWAY" --checkpoint-interval "20 s" --rollover-interval "4 s" \
    --kafka-delivery "$4" --secret "KAFKA_PASSWORD=file:$2" --secret "TRUSTSTORE_PASSWORD=env:KTRA_TEST_TRUSTSTORE_PASSWORD" \
    > "$WORK/ktra-last.txt" 2>&1 || true
  cat "$WORK/ktra-last.txt" >> "$WORK/ktra-output.txt"
  grep -oE "job [0-9a-f]{32}" "$WORK/ktra-last.txt" | head -1 | awk '{print $2}' || true
}
produce() { docker exec -i "$BROKER" $KAFKA/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ktra_in \
  --property parse.key=true --property key.separator=: >/dev/null 2>&1; }
read_topic() { # topic, isolation level
  docker exec "$BROKER" $KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$1" --from-beginning \
    --isolation-level "$2" --property print.key=true --timeout-ms 15000 2>/dev/null | grep -v '^$' || true
}
completed_checkpoints() { curl -s "http://127.0.0.1:8081/jobs/$1/checkpoints" | python3 -c "import json,sys; print(json.load(sys.stdin)['counts']['completed'])"; }

echo "Starting Kafka ($IMAGE) with SASL_SSL, and Flink"
docker run -d --name "$BROKER" -p 127.0.0.1:9093:9093 -v "$WORK/broker-config:/mnt/shared/config" \
  -v "$WORK/certs:/mnt/certs:ro" "$IMAGE" >/dev/null
for i in $(seq 1 30); do
  docker exec "$BROKER" $KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break; sleep 2
done
docker exec "$BROKER" $KAFKA/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users \
  --entity-name ktra-scram --add-config "SCRAM-SHA-512=[password=$SCRAM_PASSWORD]" >/dev/null
for t in ktra_in out_eo out_alo out_bad; do
  docker exec "$BROKER" $KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --partitions 1 >/dev/null 2>&1
done
printf 'k1:alpha\nk2:beta\nk3:Mixed Case msg\n' | produce
"$FLINK_HOME/bin/start-cluster.sh" >/dev/null; sleep 5
"$FLINK_HOME/bin/sql-gateway.sh" start -Dsql-gateway.endpoint.rest.address=127.0.0.1 >/dev/null; sleep 8

# 1. A wrong password.
JB="$(start_job "$WORK/ktr/wrong.ktr" "$WORK/secrets/wrong" "$WORK/out-bad" exactly-once)"
[ -n "$JB" ] || { echo "FAIL  the job with the wrong password was not submitted"; cat "$WORK/ktra-output.txt"; exit 1; }
sleep 25
EXC="$(curl -s "http://127.0.0.1:8081/jobs/$JB/exceptions")"
if echo "$EXC" | grep -q "Authentication failed"; then echo "PASS  the broker refuses the wrong password (Authentication failed)"; else echo "FAIL  no authentication error for the wrong password"; echo "$EXC" | head -c 600; echo; FAILED=1; fi
ktra stop "$JB" --gateway "$GATEWAY" >/dev/null 2>&1 || true

# 2 and 3. The jobs with the right passwords. The second starts later, so that their checkpoints are apart.
JE="$(start_job "$WORK/ktr/scram.ktr" "$WORK/secrets/scram" "$WORK/out-eo" exactly-once)"
[ -n "$JE" ] || { echo "FAIL  the exactly-once job did not start"; cat "$WORK/ktra-output.txt"; exit 1; }
sleep 10
JA="$(start_job "$WORK/ktr/plain.ktr" "$WORK/secrets/plain" "$WORK/out-alo" at-least-once)"
[ -n "$JA" ] || { echo "FAIL  the at-least-once job did not start"; cat "$WORK/ktra-output.txt"; exit 1; }
sleep 35
EXPECTED3="$(printf 'k1\tALPHA\nk2\tBETA\nk3\tMIXED CASE MSG')"
check "SCRAM-SHA-512 over TLS, exactly-once: the messages arrive, once a checkpoint commits them" "$EXPECTED3" "$(read_topic out_eo read_committed)"
check "PLAIN over TLS, at-least-once: the messages arrive" "$EXPECTED3" "$(read_topic out_alo read_uncommitted)"
if [ "$FAILED" = 1 ]; then
  echo "--- why: job exceptions and Kafka messages in the TaskManager log"
  for j in "$JE" "$JA"; do curl -s "http://127.0.0.1:8081/jobs/$j/exceptions" | head -c 1500; echo; done
  grep -hiE "kafka|sasl|ssl|authentic" "$WORK/log/"*taskexecutor*.log 2>/dev/null | grep -iE "warn|error" | sort | uniq -c | sort -rn | head -15
  docker logs "$BROKER" 2>&1 | grep -iE "authentic|ssl|error" | tail -10
fi

# 4. A crash between checkpoints of the exactly-once job: right after one of its checkpoints, send 100 messages, then
# kill the TaskManager before the next checkpoint. Flink restores both jobs from their last checkpoints and reads
# the 100 messages again.
BEFORE="$(completed_checkpoints "$JE")"
for i in $(seq 1 60); do [ "$(completed_checkpoints "$JE")" -gt "$BEFORE" ] && break; sleep 0.5; done
for i in $(seq 1 100); do echo "b$i:burst $i"; done | produce
sleep 5
pkill -9 -f TaskManagerRunner || true; sleep 3
"$FLINK_HOME/bin/taskmanager.sh" start >/dev/null; sleep 60
ALO_ALL="$(read_topic out_alo read_uncommitted)"
EO_COMMITTED="$(read_topic out_eo read_committed)"
EO_ALL="$(read_topic out_eo read_uncommitted)"
ALO_N="$(echo "$ALO_ALL" | grep -c . || true)"; ALO_U="$(echo "$ALO_ALL" | sort -u | grep -c . || true)"
EO_N="$(echo "$EO_COMMITTED" | grep -c . || true)"; EO_U="$(echo "$EO_COMMITTED" | sort -u | grep -c . || true)"
echo "INFO  at-least-once: $ALO_N messages, $ALO_U different. exactly-once, read_committed: $EO_N, $EO_U different; read_uncommitted: $(echo "$EO_ALL" | grep -c . || true)"
if [ "$ALO_U" = "103" ] && [ "$ALO_N" -gt 103 ]; then echo "PASS  the crash made the at-least-once job send duplicates, so the test can tell"; else echo "FAIL  the at-least-once job has no duplicates ($ALO_N messages, $ALO_U different), so the test proved nothing"; FAILED=1; fi
check "exactly-once: a read_committed reader sees each of the 103 messages once" "103 103" "$EO_N $EO_U"
for j in "$JE" "$JA"; do
  R="$(curl -s "http://127.0.0.1:8081/jobs/$j/checkpoints" | python3 -c "import json,sys; print(json.load(sys.stdin)['counts']['restored'])")"
  if [ "$R" -ge 1 ]; then echo "PASS  job $j was restored from a checkpoint"; else echo "FAIL  job $j was not restored, so the crash proved nothing"; FAILED=1; fi
done

# 5. Passwords.
LEAK=0
for p in "$SCRAM_PASSWORD" "$PLAIN_PASSWORD" "$WRONG_PASSWORD" "$TRUST_PASSWORD"; do
  grep -qF -- "$p" "$WORK/ktra-output.txt" && LEAK=1
done
check "no password shows in anything ktra printed" "0" "$LEAK"
FLINK_LEAK=0
for p in "$SCRAM_PASSWORD" "$PLAIN_PASSWORD" "$TRUST_PASSWORD"; do grep -rqF -- "$p" "$WORK/log" && FLINK_LEAK=1; done
if [ "$FLINK_LEAK" = 1 ]; then echo "INFO  Flink's own logs contain a password (the cluster has the table options)"; else echo "INFO  Flink's own logs do not contain a password"; fi

ktra stop "$JE" --gateway "$GATEWAY" >/dev/null 2>&1 || true
ktra stop "$JA" --gateway "$GATEWAY" >/dev/null 2>&1 || true
exit $FAILED
