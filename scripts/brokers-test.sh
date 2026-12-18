#!/usr/bin/env bash
# MQTT, Redis, PostgreSQL and AMQP event targets end to end, against brokers in Docker on the
# host network: Mosquitto, Redis with a password, PostgreSQL with SCRAM-SHA-256 logins and TLS
# under a test CA, and RabbitMQ. Two puts and a delete reach each one. MQTT delivers at QoS 1. Redis and PostgreSQL
# keep every record in access format, and the latest record of each object in namespace
# format, where the deleted object is gone. AMQP sends to a queue that publisher confirms
# vouch for. MQTT at QoS 0 is confirmed by a ping. An AMQP record no queue takes waits in the
# queue, as unsent. Then Redis stops, a put waits for it, and arrives once it is back.
#   scripts/brokers-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9580}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=; SUB=
C="objelith-test-mq objelith-test-rd objelith-test-pg objelith-test-rmq"
trap 'kill -9 $SERVER $SUB 2>/dev/null; docker rm -f $C > /dev/null 2>&1; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
d() { docker run -d --rm --network host --name "$@" > /dev/null || fail "docker run $1"; }
d objelith-test-mq eclipse-mosquitto:2 mosquitto -p 11883
d objelith-test-rd redis:7-alpine redis-server --port 16379 --requirepass redispass --save ''
ec="-newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes"
{ openssl req -x509 $ec -subj /CN=test-ca -days 1 -keyout "$WORK/ca.key" -out "$WORK/ca.crt" &&
  openssl req $ec -subj /CN=127.0.0.1 -keyout "$WORK/pg.key" -out "$WORK/pg.csr" &&
  openssl x509 -req -in "$WORK/pg.csr" -CA "$WORK/ca.crt" -CAkey "$WORK/ca.key" -days 1 -extfile <(echo subjectAltName=IP:127.0.0.1) -out "$WORK/pg.crt"; } 2> /dev/null || fail "openssl"
chmod 644 "$WORK/pg.key"
# PostgreSQL reads its key only if the postgres user owns it, alone.
d objelith-test-pg -e POSTGRES_USER=app -e POSTGRES_PASSWORD=pgpass -e PGPORT=15432 -v "$WORK:/tls-in:ro" --entrypoint sh postgres:17-alpine -c \
  'mkdir /tls && cp /tls-in/pg.crt /tls-in/pg.key /tls && chown postgres /tls/* && chmod 600 /tls/pg.key && exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tls/pg.crt -c ssl_key_file=/tls/pg.key'

d objelith-test-rmq -e RABBITMQ_NODE_PORT=35672 rabbitmq:4-alpine
rd() { docker exec objelith-test-rd redis-cli -p 16379 -a redispass --no-auth-warning "$@"; }
pg() { docker exec objelith-test-pg psql -p 15432 -U app -tAc "$1"; }
ready() { for _ in $(seq 120); do "$@" > /dev/null 2>&1 && return; sleep 0.5; done; fail "not ready: $*"; }
ready rd ping
ready pg "select 1"
# As root, the check could create the Erlang cookie first, which the server then cannot read.
ready docker exec -u rabbitmq objelith-test-rmq rabbitmq-diagnostics -q check_port_connectivity
ready docker exec objelith-test-mq mosquitto_pub -p 11883 -t ping -m x

export OBJELITH_ACCESS_KEY=targetkey OBJELITH_SECRET_KEY=targetsecret OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_NOTIFY_MQTT_ADDRESS_MQ=127.0.0.1:11883 OBJELITH_NOTIFY_MQTT_TOPIC_MQ=objelith/events
export OBJELITH_NOTIFY_MQTT_ADDRESS_M0=127.0.0.1:11883 OBJELITH_NOTIFY_MQTT_TOPIC_M0=objelith/qos0 OBJELITH_NOTIFY_MQTT_QOS_M0=0
export OBJELITH_NOTIFY_REDIS_ADDRESS_RL=127.0.0.1:16379 OBJELITH_NOTIFY_REDIS_KEY_RL=events OBJELITH_NOTIFY_REDIS_PASSWORD_RL=redispass
export OBJELITH_NOTIFY_REDIS_ADDRESS_RN=127.0.0.1:16379 OBJELITH_NOTIFY_REDIS_KEY_RN=objects OBJELITH_NOTIFY_REDIS_FORMAT_RN=namespace OBJELITH_NOTIFY_REDIS_PASSWORD_RN=redispass
export OBJELITH_NOTIFY_POSTGRES_ADDRESS_PL=127.0.0.1:15432 OBJELITH_NOTIFY_POSTGRES_TABLE_PL=events OBJELITH_NOTIFY_POSTGRES_USERNAME_PL=app OBJELITH_NOTIFY_POSTGRES_PASSWORD_PL=pgpass
export OBJELITH_NOTIFY_POSTGRES_ADDRESS_PN=127.0.0.1:15432 OBJELITH_NOTIFY_POSTGRES_TABLE_PN=objects OBJELITH_NOTIFY_POSTGRES_FORMAT_PN=namespace OBJELITH_NOTIFY_POSTGRES_USERNAME_PN=app OBJELITH_NOTIFY_POSTGRES_PASSWORD_PN=pgpass
export OBJELITH_NOTIFY_POSTGRES_ADDRESS_PT=127.0.0.1:15432 OBJELITH_NOTIFY_POSTGRES_TABLE_PT=tls_events OBJELITH_NOTIFY_POSTGRES_TLS_PT=on OBJELITH_NOTIFY_POSTGRES_USERNAME_PT=app OBJELITH_NOTIFY_POSTGRES_PASSWORD_PT=pgpass OBJELITH_TLS_CA=$WORK/ca.crt
export OBJELITH_NOTIFY_AMQP_ADDRESS_AQ=127.0.0.1:35672 OBJELITH_NOTIFY_AMQP_ROUTING_KEY_AQ=objelith-events
export OBJELITH_NOTIFY_AMQP_ADDRESS_AX=127.0.0.1:35672 OBJELITH_NOTIFY_AMQP_EXCHANGE_AX=amq.direct OBJELITH_NOTIFY_AMQP_ROUTING_KEY_AX=nobody
"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }

docker exec objelith-test-mq mosquitto_sub -p 11883 -q 1 -t objelith/events -t objelith/qos0 -v -C 6 -W 30 > "$WORK/mqtt" & SUB=$!
sleep 0.5
s3 -X PUT "$EP/bkt" > /dev/null || fail "create bucket"
queues=""
for id in MQ:mqtt M0:mqtt RL:redis RN:redis PL:postgres PN:postgres PT:postgres AQ:amqp AX:amqp; do
  queues+="<QueueConfiguration><Queue>arn:objelith:sqs::$id</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>"
done
s3 -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration>$queues</NotificationConfiguration>" > /dev/null || fail "notification configuration"
echo a | s3 -T - "$EP/bkt/a" > /dev/null
echo b | s3 -T - "$EP/bkt/b" > /dev/null
s3 -X DELETE "$EP/bkt/a" > /dev/null

until_eq() { # expected command...
  local want=$1 got; shift
  for _ in $(seq 100); do got=$("$@" 2>&1); [ "$got" = "$want" ] && return; sleep 0.2; done
  fail "$* gave '$got', not '$want'"
}
wait $SUB; SUB=
for topic in objelith/events objelith/qos0; do
  [ "$(grep "^$topic " "$WORK/mqtt" | grep -o '"eventName":"[^"]*"' | tr '\n' ' ')" = '"eventName":"ObjectCreated:Put" "eventName":"ObjectCreated:Put" "eventName":"ObjectRemoved:Delete" ' ] || fail "MQTT $topic got: $(cat "$WORK/mqtt")"
done
echo "ok: MQTT: 3 records on objelith/events at QoS 1, and on objelith/qos0 at QoS 0"
until_eq 3 rd llen events
until_eq bkt/b rd hkeys objects
echo "ok: Redis: 3 records in list events; hash objects holds only bkt/b"
until_eq 3 pg "select count(*) from events"
until_eq "bkt/b|ObjectCreated:Put" pg "select key, value->'Records'->0->>'eventName' from objects"
until_eq 3 pg "select count(*) from tls_events"
until_eq "1|3" pg "select count(*) filter (where ssl), count(*) from pg_stat_ssl join pg_stat_activity using (pid) where application_name = 'objelith'"
grep -q "^$(date -u +%Y-%m-%d)" <<< "$(pg "select event_time from events order by event_time limit 1")" || fail "event_time"
echo "ok: PostgreSQL, logging in with SCRAM-SHA-256: 3 rows in events, and over TLS in tls_events; objects holds only bkt/b"
until_eq "objelith-events	3" docker exec objelith-test-rmq rabbitmqctl -q list_queues name messages --no-table-headers
echo "ok: AMQP: 3 confirmed records in the durable queue objelith-events"
grep -q '"arn:objelith:sqs::AX:amqp": [1-9]' <<< "$("$BIN" admin queue | grep -A2 '"waiting"')" || fail "unroutable records not waiting: $("$BIN" admin queue)"
grep -q "AX:amqp: no queue took the record: 312 NO_ROUTE" "$WORK/server.log" || fail "no NO_ROUTE warning"
echo "ok: AMQP: a record no queue takes waits, with the broker's NO_ROUTE"

docker stop -t 1 objelith-test-rd > /dev/null
echo c | s3 -T - "$EP/bkt/c" > /dev/null || fail "a put while Redis is down"
until_eq 1 docker exec objelith-test-pg psql -p 15432 -U app -tAc "select count(*) from objects where key = 'bkt/c'"
sleep 1
d objelith-test-rd redis:7-alpine redis-server --port 16379 --requirepass redispass --save ''
ready rd ping
until_eq "bkt/c" rd hkeys objects
until_eq 1 rd llen events
echo "ok: a record waits while Redis is down, and arrives once it is back"
