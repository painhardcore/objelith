#!/usr/bin/env bash
# Kafka over TLS with each SASL login (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512), and NATS requiring
# TLS, against real brokers in Docker (nats:2-alpine and apache/kafka, host network), both with a
# certificate from a test CA that objelith trusts through OBJELITH_TLS_CA. A bucket sends its
# records to both: each must get them in order. A wrong Kafka password must keep records queued,
# not lose them.
#   scripts/targets-tls-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9580}; EP=http://127.0.0.1:$PORT
NATS_PORT=$((PORT + 1)); KAFKA_PORT=$((PORT + 2)) # Kafka also takes the next two ports
NATS=objelith-test-tls-nats-$PORT; KAFKA=objelith-test-tls-kafka-$PORT
WORK=$(mktemp -d); SERVER=; SUB=
trap 'kill -9 $SERVER $SUB 2>/dev/null; docker rm -f $NATS $KAFKA > /dev/null 2>&1; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=tlskey OBJELITH_SECRET_KEY=tlssecret OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_TLS_CA=$WORK/c/ca.pem
export OBJELITH_NOTIFY_KAFKA_BROKERS_K1=127.0.0.1:$KAFKA_PORT OBJELITH_NOTIFY_KAFKA_TOPIC_K1=objects OBJELITH_NOTIFY_KAFKA_TLS_K1=on
export OBJELITH_NOTIFY_KAFKA_SASL_USERNAME_K1=alice OBJELITH_NOTIFY_KAFKA_SASL_PASSWORD_K1=wrong
export OBJELITH_NOTIFY_NATS_ADDRESS_N1=127.0.0.1:$NATS_PORT OBJELITH_NOTIFY_NATS_SUBJECT_N1=objects.events OBJELITH_NOTIFY_NATS_TOKEN_N1=natstoken
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; grep -v K1 "$WORK/server.log" | tail -5; exit 1; }

mkdir "$WORK/c" && cd "$WORK/c" || exit 1
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=test-ca -addext keyUsage=critical,keyCertSign,cRLSign 2> /dev/null
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj /CN=127.0.0.1 2> /dev/null
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out server.pem -days 1 -extfile <(echo "subjectAltName=IP:127.0.0.1") 2> /dev/null
openssl pkcs12 -export -in server.pem -inkey server.key -out keystore.p12 -passout pass:storepass && echo storepass > storepass
chmod 755 . && chmod 644 ./* || fail "test certificates"
cd - > /dev/null || exit 1

docker run -d --name $NATS --network host -v "$WORK/c:/c:ro" nats:2-alpine -a 127.0.0.1 -p $NATS_PORT --auth natstoken \
  --tls --tlscert /c/server.pem --tlskey /c/server.key > /dev/null || fail "cannot start NATS"
# SASL_SSL for clients; a plain listener for the broker itself and the test's consumer.
# The image's start script wants a password-protected keystore under /etc/kafka/secrets.
docker run -d --name $KAFKA --network host -v "$WORK/c:/etc/kafka/secrets:ro" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=SASL_SSL://127.0.0.1:$KAFKA_PORT,CONTROLLER://127.0.0.1:$((KAFKA_PORT + 1)),BROKER://127.0.0.1:$((KAFKA_PORT + 2)) \
  -e KAFKA_ADVERTISED_LISTENERS=SASL_SSL://127.0.0.1:$KAFKA_PORT,BROKER://127.0.0.1:$((KAFKA_PORT + 2)) \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,SASL_SSL:SASL_SSL -e KAFKA_INTER_BROKER_LISTENER_NAME=BROKER \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:$((KAFKA_PORT + 1)) \
  -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512 \
  -e KAFKA_LISTENER_NAME_SASL__SSL_PLAIN_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required user_alice="alice-secret";' \
  -e KAFKA_LISTENER_NAME_SASL__SSL_SCRAM___SHA___256_SASL_JAAS_CONFIG='org.apache.kafka.common.security.scram.ScramLoginModule required;' \
  -e KAFKA_LISTENER_NAME_SASL__SSL_SCRAM___SHA___512_SASL_JAAS_CONFIG='org.apache.kafka.common.security.scram.ScramLoginModule required;' \
  -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_KEYSTORE_FILENAME=keystore.p12 \
  -e KAFKA_SSL_KEYSTORE_CREDENTIALS=storepass -e KAFKA_SSL_KEY_CREDENTIALS=storepass -e KAFKA_OPTS=-Dunused=1 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:latest > /dev/null || fail "cannot start Kafka"
KT="docker exec $KAFKA /opt/kafka/bin"; PLAIN=127.0.0.1:$((KAFKA_PORT + 2))
for _ in $(seq 60); do $KT/kafka-topics.sh --bootstrap-server $PLAIN --create --if-not-exists --topic objects > /dev/null 2>&1 && break; sleep 1; done
grep -qx objects <<< "$($KT/kafka-topics.sh --bootstrap-server $PLAIN --list 2>/dev/null)" || fail "Kafka did not start: $(docker logs $KAFKA 2>&1 | grep -iE 'error|exception' | head -3)"

# A NATS subscriber over TLS, writing each message's event and key as a line.
cat > "$WORK/sub.py" <<'EOF'
import json, socket, ssl, sys, time
port, ca, out, ready = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
ctx = ssl.create_default_context(cafile=ca)
while True:
    try:
        raw = socket.create_connection(("127.0.0.1", port)); raw.recv(4096)  # INFO, in the clear
        s = ctx.wrap_socket(raw, server_hostname="127.0.0.1"); f = s.makefile("rb")
        s.sendall(b'CONNECT {"verbose":false,"auth_token":"natstoken"}\r\nSUB objects.events 1\r\nPING\r\n')
        while True:
            line = f.readline()
            if not line: break
            if line.startswith(b"PING"): s.sendall(b"PONG\r\n")
            elif line.startswith(b"PONG"): open(ready, "w").close()  # subscribed
            elif line.startswith(b"MSG"):
                body = f.read(int(line.split()[-1])); f.read(2)
                r = json.loads(body)["Records"][0]
                with open(out, "a") as o: o.write(f'{r["eventName"]} {r["s3"]["object"]["key"]}\n')
    except OSError: pass
    time.sleep(0.2)
EOF
touch "$WORK/nats"
python3 -I "$WORK/sub.py" $NATS_PORT "$WORK/c/ca.pem" "$WORK/nats" "$WORK/subscribed" & SUB=$!
# Core NATS drops messages nobody subscribes to yet.
for _ in $(seq 100); do [ -e "$WORK/subscribed" ] && break; sleep 0.1; done; [ -e "$WORK/subscribed" ] || fail "the NATS subscriber did not connect"

start() { "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!; for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done; }
start
s3 -X PUT "$EP/bkt" > /dev/null || fail "create bucket"
s3 -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration>\
<QueueConfiguration><Id>k</Id><Queue>arn:objelith:sqs::K1:kafka</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration>\
<QueueConfiguration><Id>n</Id><Queue>arn:objelith:sqs::N1:nats</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration>\
</NotificationConfiguration>" > /dev/null || fail "PUT notification"
for k in a b c; do echo "$k" | s3 -T - "$EP/bkt/$k" > /dev/null || fail "PUT $k"; done
want="ObjectCreated:Put a
ObjectCreated:Put b
ObjectCreated:Put c"

for _ in $(seq 150); do [ "$(wc -l < "$WORK/nats")" -ge 3 ] && break; sleep 0.1; done
[ "$(cat "$WORK/nats")" = "$want" ] || fail "NATS got: $(cat "$WORK/nats")"
echo "ok: NATS over TLS got 3 records in order"

for _ in $(seq 100); do grep -q "arn:objelith:sqs::K1:kafka: .*retrying" "$WORK/server.log" && break; sleep 0.2; done
grep -qi "auth" <<< "$(grep -m1 "arn:objelith:sqs::K1:kafka: .*retrying" "$WORK/server.log")" || fail "wrong password not reported: $(grep K1 "$WORK/server.log" | head -2)"
echo "ok: a wrong Kafka password is refused and the records stay queued"

kill $SERVER; wait $SERVER 2>/dev/null
export OBJELITH_NOTIFY_KAFKA_SASL_PASSWORD_K1=alice-secret
start
kafka_records() {
  $KT/kafka-console-consumer.sh --bootstrap-server $PLAIN --topic objects --from-beginning --timeout-ms 8000 2>/dev/null |
    python3 -Ic 'import json,sys; [print(r["eventName"], r["s3"]["object"]["key"]) for l in sys.stdin for r in json.loads(l)["Records"]]'
}
got=; for _ in $(seq 10); do got=$(kafka_records); [ "$(wc -l <<< "$got")" -ge 3 ] && break; sleep 1; done
[ "$got" = "$want" ] || fail "Kafka got: $got"
echo "ok: Kafka over TLS with SASL PLAIN got the 3 queued records in order after a restart with the right password"

for m in SCRAM-SHA-256 SCRAM-SHA-512; do
  # "=" and "," have a meaning of their own in SCRAM's messages.
  $KT/kafka-configs.sh --bootstrap-server $PLAIN --alter --add-config "$m=[password=scram-$m]" --entity-type users --entity-name "bob=$m" > /dev/null 2>&1 || fail "cannot add a $m user"
  kill $SERVER; wait $SERVER 2>/dev/null
  export OBJELITH_NOTIFY_KAFKA_SASL_MECHANISM_K1=$m OBJELITH_NOTIFY_KAFKA_SASL_USERNAME_K1="bob=$m" OBJELITH_NOTIFY_KAFKA_SASL_PASSWORD_K1=scram-$m
  start
  echo x | s3 -T - "$EP/bkt/$m" > /dev/null || fail "PUT $m"
  want="$want
ObjectCreated:Put $m"
  got=; for _ in $(seq 5); do got=$(kafka_records); [ "$got" = "$want" ] && break; sleep 1; done
  [ "$got" = "$want" ] || fail "Kafka with $m got: $got; $(grep K1 "$WORK/server.log" | tail -2)"
  echo "ok: a $m login delivers"
done
