#!/usr/bin/env bash
# Jobs a target refuses for good are set aside: a webhook that answers 400 to some keys' records,
# and a replication remote whose bucket is missing. They must not block the jobs behind them,
# must show in `objelith admin queue` and the metrics across a restart, and must come back with
# queue-retry and go with queue-drop. A webhook that is down must not have its records set aside.
#   scripts/queue-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9670}; DST_PORT=$((PORT + 1)); HOOK_PORT=$((PORT + 2)); EP=http://127.0.0.1:$PORT; DST=http://127.0.0.1:$DST_PORT
WORK=$(mktemp -d -p /var/tmp); SERVER=; REMOTE=; HOOK=
trap 'kill -9 $SERVER $REMOTE $HOOK 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=queuekey OBJELITH_SECRET_KEY=queuesecret OBJELITH_ENDPOINT=$EP
HOOK_ARN=arn:objelith:sqs::T1:webhook; REMOTE_ARN=arn:objelith:s3::R1
src() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
dst() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "dstkey:dstsecret123" "$@"; }
admin() { "$BIN" admin "$@" 2> "$WORK/admin.err" || fail "admin $*: $(cat "$WORK/admin.err")"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/src.log"; exit 1; }
up() { for _ in $(seq 50); do curl -s -o /dev/null "$1" && return; sleep 0.1; done; fail "$1 did not start"; }
eventually() { # what command...
  local what=$1; shift
  for _ in $(seq 150); do "$@" && return; sleep 0.1; done
  fail "$what"
}
metric() { grep -q "^objelith_$1 $2$" <<< "$(curl -s "$EP/_metrics")"; }
hooked() { grep -qx "$1" "$WORK/got"; }
copied() { dst -o /dev/null "$DST/$1" 2>/dev/null; }
start_src() {
  OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_T1=http://127.0.0.1:$HOOK_PORT/hook \
    OBJELITH_REMOTE_ENDPOINT_R1=$DST OBJELITH_REMOTE_ACCESS_KEY_R1=dstkey OBJELITH_REMOTE_SECRET_KEY_R1=dstsecret123 \
    "$BIN" "$WORK/src" >> "$WORK/src.log" 2>&1 & SERVER=$!
  up "$EP"
}
start_dst() {
  OBJELITH_LISTEN=127.0.0.1:$DST_PORT OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 "$BIN" "$WORK/dst" >> "$WORK/dst.log" 2>&1 & REMOTE=$!
  up "$DST"
}
# Answers 400 to records of keys starting with "bad", until the file argv[3] exists.
cat > "$WORK/hook.py" <<'EOF'
import http.server, json, os, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        key = json.loads(body)["Records"][0]["s3"]["object"]["key"]
        if key.startswith("bad") and not os.path.exists(sys.argv[3]):
            self.send_response(400)
        else:
            with open(sys.argv[2], "a") as f:
                f.write(key + "\n")
            self.send_response(200)
        self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
start_hook() {
  python3 -I "$WORK/hook.py" "$HOOK_PORT" "$WORK/got" "$WORK/accept" & HOOK=$!
  up "http://127.0.0.1:$HOOK_PORT"
}
touch "$WORK/got"

start_dst; start_hook; start_src
dst -X PUT "$DST/dst" > /dev/null || fail "create remote bucket"
src -X PUT "$EP/bkt" > /dev/null || fail "create bucket"
src -X PUT "$EP/bkt?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null || fail "versioning"
# lost/ goes to a remote bucket that does not exist; everything else to one that does.
src -X PUT "$EP/bkt?replication" -d "<ReplicationConfiguration><Role>r</Role>\
<Rule><ID>lost</ID><Status>Enabled</Status><Filter><Prefix>lost/</Prefix></Filter><Destination><Bucket>arn:objelith:s3::R1:missing</Bucket></Destination></Rule>\
<Rule><ID>all</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:objelith:s3::R1:dst</Bucket></Destination></Rule>\
</ReplicationConfiguration>" > /dev/null || fail "PUT replication"
src -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration><QueueConfiguration><Id>all</Id><Queue>$HOOK_ARN</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>" > /dev/null || fail "PUT notification"

echo body > "$WORK/body"
for k in bad-1 lost/x good-1; do src -T "$WORK/body" "$EP/bkt/$k" > /dev/null || fail "PUT $k"; done
eventually "the record behind a refused one was not delivered" hooked good-1
eventually "the job behind a refused one was not copied" copied dst/good-1
eventually "refused jobs were not set aside" metric events_parked 2
eventually "jobs still waiting" metric events_queued 0
hooked bad-1 && fail "the webhook took the record it refuses"
grep -q "setting record .* aside after 5 attempts" "$WORK/src.log" || fail "no set-aside logged"
echo "ok: a webhook record answered 400 and a job for a missing remote bucket were set aside; the jobs behind them went through"

kill -9 $SERVER; wait $SERVER 2>/dev/null; start_src
admin queue > "$WORK/queue.json"
python3 -I - "$WORK/queue.json" "$HOOK_ARN" "$REMOTE_ARN" <<'EOF' || fail "admin queue: $(cat "$WORK/queue.json")"
import json, sys
q = json.load(open(sys.argv[1])); hook, remote = sys.argv[2], sys.argv[3]
assert q["waiting"] == {}, q["waiting"]
assert q["parked"] == {hook: 1, remote: 1}, q["parked"]
jobs = {j["target"]: j for j in q["jobs"]}
assert jobs[hook]["key"] == "bkt/bad-1" and "400" in jobs[hook]["error"], jobs[hook]
assert jobs[remote]["key"] == "bkt/lost/x" and "NoSuchBucket" in jobs[remote]["error"], jobs[remote]
assert all(j["attempts"] >= 5 and j["parked"].endswith("Z") for j in q["jobs"]), q["jobs"]
EOF
echo "ok: admin queue lists both, with their keys, attempts and errors, after a restart"

number() { # target key
  python3 -I -c 'import json, sys; print(next(j["number"] for j in json.load(open(sys.argv[1]))["jobs"] if j["target"] == sys.argv[2] and j["key"] == sys.argv[3]))' "$WORK/queue.json" "$1" "$2"
}
touch "$WORK/accept"
grep -q '"jobs": 1' <<< "$(admin queue-retry "$HOOK_ARN" "$(number "$HOOK_ARN" bkt/bad-1)")" || fail "queue-retry of one record"
eventually "the retried record was not delivered" hooked bad-1
"$BIN" admin queue-retry "$HOOK_ARN" 999999 > /dev/null 2>&1 && fail "retried a record that is not set aside"
echo "ok: queue-retry of one record delivered it"

grep -q '"jobs": 1' <<< "$(admin queue-drop "$REMOTE_ARN")" || fail "queue-drop of a target's jobs"
metric events_parked 0 || fail "a dropped job is still counted"
src -T "$WORK/body" "$EP/bkt/lost/y" > /dev/null || fail "PUT lost/y"
eventually "lost/y was not set aside" metric events_parked 1
dst -X PUT "$DST/missing" > /dev/null || fail "create the missing remote bucket"
grep -q '"jobs": 1' <<< "$(admin queue-retry)" || fail "queue-retry of all"
eventually "the retried job was not copied" copied missing/lost/y
copied missing/lost/x && fail "a dropped job was copied"
echo "ok: queue-drop deleted a target's job; queue-retry of all copied one once its bucket existed"

kill -9 $HOOK; wait $HOOK 2>/dev/null
src -T "$WORK/body" "$EP/bkt/good-2" > /dev/null || fail "PUT good-2"
sleep 4 # longer than the backoff of 5 attempts
metric events_parked 0 || fail "a record for a webhook that is down was set aside"
metric events_queued 1 || fail "the record for a webhook that is down is not waiting"
start_hook
eventually "the record did not arrive once the webhook was back" hooked good-2
eventually "jobs still waiting" metric events_queued 0
echo "ok: a record for a webhook that is down waited, and arrived when it came back"
