#!/usr/bin/env bash
# Kafka and NATS notification targets and the audit log, end to end, against real brokers in
# Docker (images nats:2-alpine and apache/kafka, on the host network). A bucket sends its records to a Kafka topic
# and a NATS subject: both must get every record in order, NATS also across an outage of its
# server. A JetStream target holds records until a stream stores them. An audit webhook must get
# a record for each request.
#   scripts/targets-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9520}; EP=http://127.0.0.1:$PORT
NATS_PORT=$((PORT + 1)); KAFKA_PORT=$((PORT + 2)); AUDIT_PORT=$((PORT + 4))
NATS=objelith-test-nats-$PORT; KAFKA=objelith-test-kafka-$PORT
WORK=$(mktemp -d); SERVER=; SUB=; AUDIT=
trap 'kill -9 $SERVER $SUB $AUDIT 2>/dev/null; docker rm -f $NATS $KAFKA > /dev/null 2>&1; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=targetskey OBJELITH_SECRET_KEY=targetssecret OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_NOTIFY_KAFKA_BROKERS_K1=127.0.0.1:$KAFKA_PORT OBJELITH_NOTIFY_KAFKA_TOPIC_K1=objects
export OBJELITH_NOTIFY_NATS_ADDRESS_N1=127.0.0.1:$NATS_PORT OBJELITH_NOTIFY_NATS_SUBJECT_N1=objects.events OBJELITH_NOTIFY_NATS_TOKEN_N1=natstoken
export OBJELITH_NOTIFY_NATS_ADDRESS_J1=127.0.0.1:$NATS_PORT OBJELITH_NOTIFY_NATS_SUBJECT_J1=js.events OBJELITH_NOTIFY_NATS_TOKEN_J1=natstoken OBJELITH_NOTIFY_NATS_JETSTREAM_J1=on
export OBJELITH_AUDIT_WEBHOOK_ENDPOINT=http://127.0.0.1:$AUDIT_PORT/audit
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }

docker run -d --name $NATS --network host nats:2-alpine -js -a 127.0.0.1 -p $NATS_PORT --auth natstoken > /dev/null || fail "cannot start NATS"
docker run -d --name $KAFKA --network host \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:$KAFKA_PORT,CONTROLLER://127.0.0.1:$((KAFKA_PORT + 1)) -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$KAFKA_PORT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:$((KAFKA_PORT + 1)) \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:latest > /dev/null || fail "cannot start Kafka"
KT="docker exec $KAFKA /opt/kafka/bin"
for _ in $(seq 60); do $KT/kafka-topics.sh --bootstrap-server 127.0.0.1:$KAFKA_PORT --create --if-not-exists --topic objects > /dev/null 2>&1 && break; sleep 1; done
grep -qx objects <<< "$($KT/kafka-topics.sh --bootstrap-server 127.0.0.1:$KAFKA_PORT --list 2>/dev/null)" || fail "Kafka did not start"

# A NATS subscriber that reconnects, writing each message's event and key as a line.
cat > "$WORK/sub.py" <<'EOF'
import json, socket, sys, time
port, out = int(sys.argv[1]), sys.argv[2]
while True:
    try:
        s = socket.create_connection(("127.0.0.1", port)); f = s.makefile("rb")
        f.readline()
        s.sendall(b'CONNECT {"verbose":false,"auth_token":"natstoken"}\r\nSUB objects.events 1\r\n')
        while True:
            line = f.readline()
            if not line: break
            if line.startswith(b"PING"): s.sendall(b"PONG\r\n")
            elif line.startswith(b"MSG"):
                body = f.read(int(line.split()[-1])); f.read(2)
                r = json.loads(body)["Records"][0]
                with open(out, "a") as o: o.write(f'{r["eventName"]} {r["s3"]["object"]["key"]}\n')
    except OSError: pass
    time.sleep(0.2)
EOF
python3 -I "$WORK/sub.py" $NATS_PORT "$WORK/nats" & SUB=$!
cat > "$WORK/audit.py" <<'EOF'
import http.server, json, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        for r in json.loads(self.rfile.read(int(self.headers["Content-Length"]))):
            with open(sys.argv[2], "a") as f: f.write(json.dumps(r) + "\n")
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
python3 -I "$WORK/audit.py" $AUDIT_PORT "$WORK/audit" & AUDIT=$!
touch "$WORK/nats" "$WORK/audit"
nats_up() { python3 -Ic "import socket,sys; s=socket.create_connection(('127.0.0.1',$NATS_PORT),1); s.settimeout(1); sys.exit(not s.recv(5).startswith(b'INFO'))" 2>/dev/null; }
for _ in $(seq 50); do nats_up && break; sleep 0.2; done; nats_up || fail "NATS did not start"
for _ in $(seq 50); do curl -s -o /dev/null http://127.0.0.1:$AUDIT_PORT && break; sleep 0.1; done

"$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
s3 -X PUT "$EP/bkt" > /dev/null || fail "create bucket"
s3 -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration>\
<QueueConfiguration><Id>k</Id><Queue>arn:objelith:sqs::K1:kafka</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>\
<QueueConfiguration><Id>n</Id><Queue>arn:objelith:sqs::N1:nats</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>\
</NotificationConfiguration>" > /dev/null || fail "PUT notification"
for k in a b c; do echo "$k" | s3 -T - "$EP/bkt/$k" > /dev/null || fail "PUT $k"; done
s3 -X DELETE "$EP/bkt/b" > /dev/null || fail "DELETE"
want="ObjectCreated:Put a
ObjectCreated:Put b
ObjectCreated:Put c
ObjectRemoved:Delete b"

wait_lines() { # file count
  for _ in $(seq 150); do [ "$(wc -l < "$1")" -ge "$2" ] && return; sleep 0.1; done
  fail "$1 has $(wc -l < "$1") lines, want $2: $(cat "$1")"
}
wait_lines "$WORK/nats" 4
[ "$(cat "$WORK/nats")" = "$want" ] || fail "NATS got: $(cat "$WORK/nats")"
echo "ok: NATS got 4 records in order"

kafka_records() {
  $KT/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:$KAFKA_PORT --topic objects --from-beginning --timeout-ms 8000 2>/dev/null |
    python3 -Ic 'import json,sys; [print(r["eventName"], r["s3"]["object"]["key"]) for l in sys.stdin for r in json.loads(l)["Records"]]'
}
got=; for _ in $(seq 10); do got=$(kafka_records); [ "$(wc -l <<< "$got")" -ge 4 ] && break; sleep 1; done
[ "$got" = "$want" ] || fail "Kafka got: $got"
echo "ok: Kafka got 4 records in order"

docker stop -t 1 $NATS > /dev/null
for k in d e; do echo "$k" | s3 -T - "$EP/bkt/$k" > /dev/null || fail "PUT $k while NATS is down"; done
sleep 2
grep -q "arn:objelith:sqs::N1:nats: .*retrying" "$WORK/server.log" || fail "no NATS retry logged"
docker start $NATS > /dev/null
wait_lines "$WORK/nats" 6
[ "$(tail -2 "$WORK/nats")" = "ObjectCreated:Put d
ObjectCreated:Put e" ] || fail "after the NATS outage: $(cat "$WORK/nats")"
echo "ok: 2 records written while NATS was down arrived when it came back"

# 1 create, 1 configuration, 5 puts, 1 delete: at least 8 S3 requests, each audited.
wait_lines "$WORK/audit" 8
python3 -I - "$WORK/audit" <<'EOF' || fail "audit records: $(head -3 "$WORK/audit")"
import json, sys
rs = [json.loads(l) for l in open(sys.argv[1])]
puts = [r for r in rs if r["api"] == "PutObject"]
assert len(puts) == 5, len(puts)
p = puts[0]
assert (p["bucket"], p["object"], p["status"], p["accessKey"], p["remoteIP"], p["method"]) == ("bkt", "a", 200, "targetskey", "127.0.0.1", "PUT"), p
assert p["userAgent"].startswith("curl/") and p["timeToResponseMs"] > 0, p
# Bytes go by Content-Length: the puts streamed without one, the configuration had one.
assert next(r for r in rs if r["api"] == "PutBucketNotification")["requestBytes"] > 300
assert any(r["api"] == "DeleteObject" and r["status"] == 204 for r in rs)
EOF
grep -q "^objelith_audit_dropped_total 0$" <<< "$(curl -s "$EP/_metrics")" || fail "audit records dropped"
echo "ok: an audit record per request, with API, bucket, key, status, access key, client and sizes"

# JetStream: a request to the JetStream API, printing the answer.
cat > "$WORK/js.py" <<'EOF'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1]))); f = s.makefile("rb"); f.readline()
body = sys.argv[3].encode()
s.sendall(b'CONNECT {"verbose":false,"auth_token":"natstoken"}\r\nSUB _INBOX.t 1\r\nPUB %s _INBOX.t %d\r\n%s\r\n' % (sys.argv[2].encode(), len(body), body))
while True:
    line = f.readline()
    if line.startswith(b"MSG"):
        print(f.read(int(line.split()[-1])).decode()); break
EOF
js() { python3 -I "$WORK/js.py" $NATS_PORT "$@"; }
s3 -X PUT "$EP/jsb" > /dev/null && s3 -X PUT "$EP/jsb?notification" -d "<NotificationConfiguration><QueueConfiguration><Id>j</Id><Queue>arn:objelith:sqs::J1:nats</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>" > /dev/null || fail "JetStream bucket"
echo x | s3 -T - "$EP/jsb/early" > /dev/null || fail "PUT early"
for _ in $(seq 50); do grep -q "J1:nats: no JetStream stream takes subject js.events" "$WORK/server.log" && break; sleep 0.1; done
grep -q "J1:nats: no JetStream stream takes subject js.events" "$WORK/server.log" || fail "a record without a stream was not held back"
grep -q '"type":"io.nats.jetstream.api.v1.stream_create_response"' <<< "$(js '$JS.API.STREAM.CREATE.EVENTS' '{"name":"EVENTS","subjects":["js.events"]}')" || fail "create the stream"
echo y | s3 -T - "$EP/jsb/late" > /dev/null || fail "PUT late"
for _ in $(seq 100); do grep -q '"messages":2,' <<< "$(js '$JS.API.STREAM.INFO.EVENTS' '')" && break; sleep 0.2; done
grep -q '"messages":2,' <<< "$(js '$JS.API.STREAM.INFO.EVENTS' '')" || fail "the stream holds $(js '$JS.API.STREAM.INFO.EVENTS' '' | grep -o '"messages":[0-9]*')"
key() { js '$JS.API.STREAM.MSG.GET.EVENTS' "{\"seq\":$1}" | python3 -Ic 'import base64,json,sys; print(json.loads(base64.b64decode(json.load(sys.stdin)["message"]["data"]))["Records"][0]["s3"]["object"]["key"])'; }
[ "$(key 1) $(key 2)" = "early late" ] || fail "the stream holds $(key 1) $(key 2)"
js '$JS.API.STREAM.MSG.GET.EVENTS' '{"seq":1}' | python3 -Ic 'import base64,json,sys; sys.exit(b"Nats-Msg-Id: " not in base64.b64decode(json.load(sys.stdin)["message"]["hdrs"]))' || fail "no Nats-Msg-Id for duplicate detection"
echo "ok: JetStream: a record waits for a stream, then the stream stores each record once, in order"
