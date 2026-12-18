#!/usr/bin/env bash
# Bucket notifications end to end: a local webhook receives the records of puts, copies,
# multipart uploads and deletes, filtered by prefix, and of reads. Then the webhook goes down, writes go on,
# the server is killed and restarted, and the webhook comes back: every record of an
# acknowledged write must arrive.
#   scripts/notify-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9500}; HOOK_PORT=$((PORT + 1)); EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=; HOOK=
trap 'kill -9 $SERVER $HOOK 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=notifykey OBJELITH_SECRET_KEY=notifysecret OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_T1=http://127.0.0.1:$HOOK_PORT/hook OBJELITH_NOTIFY_WEBHOOK_AUTH_TOKEN_T1=hooktoken
ARN=arn:objelith:sqs::T1:webhook
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
cat > "$WORK/hook.py" <<'EOF'
import http.server, json, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        r = json.loads(body)["Records"][0]
        with open(sys.argv[2], "a") as f:
            f.write(f'{r["eventName"]} {r["s3"]["object"]["key"]} {self.headers.get("Authorization")}\n')
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
hook() {
  python3 -I "$WORK/hook.py" "$HOOK_PORT" "$WORK/got" & HOOK=$!
  for _ in $(seq 50); do curl -s -o /dev/null "http://127.0.0.1:$HOOK_PORT" && return; sleep 0.1; done
  fail "webhook did not start"
}
touch "$WORK/got"
wait_events() { # count
  for _ in $(seq 100); do [ "$(wc -l < "$WORK/got")" -ge "$1" ] && return; sleep 0.1; done
  fail "webhook got $(wc -l < "$WORK/got") records, want $1: $(cat "$WORK/got")"
}

hook; start
s3 -X PUT "$EP/bkt" > /dev/null
s3 -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration><QueueConfiguration><Id>missing</Id><Queue>arn:objelith:sqs::NOPE:webhook</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>" > /dev/null 2>&1 && fail "accepted an unknown ARN"
CONF="<NotificationConfiguration><QueueConfiguration><Id>imgs</Id><Queue>$ARN</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event><Filter><S3Key><FilterRule><Name>prefix</Name><Value>img/</Value></FilterRule></S3Key></Filter></QueueConfiguration></NotificationConfiguration>"
s3 -X PUT "$EP/bkt?notification" -d "$CONF" > /dev/null || fail "PUT notification"
grep -q "<Queue>$ARN</Queue>" <<< "$(s3 "$EP/bkt?notification")" || fail "GET notification"
echo "ok: configuration stored; unknown ARNs refused"

head -c 1000 /dev/urandom > "$WORK/small"; head -c 6000000 /dev/urandom > "$WORK/large"
s3 -T "$WORK/small" "$EP/bkt/img/a%20b" > /dev/null || fail "PUT"
s3 -T "$WORK/large" "$EP/bkt/img/large" > /dev/null
s3 -T "$WORK/small" "$EP/bkt/doc/skipped" > /dev/null
s3 -X PUT -H "x-amz-copy-source: /bkt/img/large" "$EP/bkt/img/copy" > /dev/null
ID=$(s3 -X POST "$EP/bkt/img/multi?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
ETAG=$(s3 -T "$WORK/small" -D - -o /dev/null "$EP/bkt/img/multi?partNumber=1&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
s3 -X POST "$EP/bkt/img/multi?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$ETAG</ETag></Part></CompleteMultipartUpload>" > /dev/null
s3 -X DELETE "$EP/bkt/img/a%20b" > /dev/null
s3 -X POST "$EP/bkt?delete" -d "<Delete><Object><Key>img/copy</Key></Object><Object><Key>doc/skipped</Key></Object></Delete>" > /dev/null
wait_events 6
sleep 0.5 # no more should come
want="ObjectCreated:Put img/a+b Bearer hooktoken
ObjectCreated:Put img/large Bearer hooktoken
ObjectCreated:Copy img/copy Bearer hooktoken
ObjectCreated:CompleteMultipartUpload img/multi Bearer hooktoken
ObjectRemoved:Delete img/a+b Bearer hooktoken
ObjectRemoved:Delete img/copy Bearer hooktoken"
[ "$(sort "$WORK/got")" = "$(sort <<< "$want")" ] || fail "records differ: $(cat "$WORK/got")"
echo "ok: 6 records for puts, copies, multipart uploads and deletes under img/; none for doc/"

READS="<QueueConfiguration><Id>reads</Id><Queue>$ARN</Queue><Event>s3:ObjectAccessed:*</Event><Filter><S3Key><FilterRule><Name>prefix</Name><Value>img/</Value></FilterRule></S3Key></Filter></QueueConfiguration>"
s3 -X PUT "$EP/bkt?notification" -d "${CONF/<\/NotificationConfiguration>/$READS</NotificationConfiguration>}" > /dev/null || fail "PUT notification with reads"
: > "$WORK/got"
s3 -o /dev/null "$EP/bkt/img/large" || fail "GET"
s3 -o /dev/null -I "$EP/bkt/img/multi" || fail "HEAD"
s3 -o /dev/null "$EP/bkt/doc/skipped" 2>/dev/null
wait_events 2
sleep 0.5
want="ObjectAccessed:Get img/large Bearer hooktoken
ObjectAccessed:Head img/multi Bearer hooktoken"
[ "$(sort "$WORK/got")" = "$(sort <<< "$want")" ] || fail "read records differ: $(cat "$WORK/got")"
s3 -X PUT "$EP/bkt?notification" -d "$CONF" > /dev/null
echo "ok: a GET and a HEAD under img/ sent ObjectAccessed records"

kill -9 $HOOK; wait $HOOK 2>/dev/null; : > "$WORK/got"
for i in 1 2 3; do s3 -T "$WORK/small" "$EP/bkt/img/during-$i" > /dev/null || fail "PUT while the webhook is down"; done
sleep 1
grep -q "$ARN: .*retrying" "$WORK/server.log" || fail "no retry logged"
kill -9 $SERVER; wait $SERVER 2>/dev/null
start
hook
wait_events 3
sleep 0.5
[ "$(sort "$WORK/got" | cut -d' ' -f2 | tr '\n' ' ')" = "img/during-1 img/during-2 img/during-3 " ] || fail "after the outage: $(cat "$WORK/got")"
echo "ok: 3 records written during a webhook outage arrived after a server crash and restart"
grep -q "^objelith_events_queued 0$" <<< "$(curl -s "$EP/_metrics")" || fail "events still queued"
echo "ok: queue empty"
