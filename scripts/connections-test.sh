#!/usr/bin/env bash
# Remotes, tiers and event targets added and removed through the admin API, with no restart,
# and a general setting changed:
# a webhook added at run time gets records, a remote added at run time gets replicas, a tier on
# it is offered to lifecycle rules, and all three are still there after a restart. A change keeps
# the fields it leaves out, such as secrets; a remote's buckets can be listed. Ones the
# environment sets can't be changed. An export holds every setting added, secrets included,
# and an import replaces them all or, refused, none. Single sign-on turns on and off at run time.
#   scripts/connections-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9650}; DST_PORT=$((PORT + 1)); HOOK_PORT=$((PORT + 2))
EP=http://127.0.0.1:$PORT; DST=http://127.0.0.1:$DST_PORT
WORK=$(mktemp -d); SERVER=; REMOTE=; HOOK=
trap 'kill -9 $SERVER $REMOTE $HOOK 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=srckey OBJELITH_SECRET_KEY=srcsecret123
export OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_FIXED=http://127.0.0.1:1/unused
src() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "srckey:srcsecret123" "$@"; }
dst() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "dstkey:dstsecret123" "$@"; }
admin() { "$BIN" admin "$@" 2>&1; }
refused() { # text admin-args...: the admin command fails, saying text
  local out; out=$(admin "${@:2}") && fail "admin ${*:2} succeeded: $out"
  echo "$out" | grep -q "$1" || fail "admin ${*:2} failed without '$1': $out"
}
fail() { echo "FAIL: $*"; tail -5 "$WORK/src.log"; exit 1; }
up() { for _ in $(seq 50); do curl -s -o /dev/null "$1" && return; sleep 0.1; done; fail "server $1 did not start"; }
start() { "$BIN" "$WORK/src" >> "$WORK/src.log" 2>&1 & SERVER=$!; up "$EP"; }
env -u OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_FIXED OBJELITH_LISTEN=127.0.0.1:$DST_PORT OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 \
  "$BIN" "$WORK/dst" >> "$WORK/dst.log" 2>&1 & REMOTE=$!
up "$DST"
cat > "$WORK/hook.py" <<'EOF'
import http.server, json, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        r = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["Records"][0]
        with open(sys.argv[2], "a") as f:
            f.write(f'{r["s3"]["object"]["key"]} {self.headers.get("Authorization")}\n')
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
python3 -I "$WORK/hook.py" "$HOOK_PORT" "$WORK/got" & HOOK=$!
up "http://127.0.0.1:$HOOK_PORT"
touch "$WORK/got"
got() { for _ in $(seq 100); do grep -qx "$1" "$WORK/got" && return; sleep 0.1; done; fail "the webhook did not get '$1': $(cat "$WORK/got")"; }
arrived() { for _ in $(seq 100); do dst -o /dev/null "$DST/dst/$1" 2>/dev/null && return; sleep 0.1; done; fail "$1 did not reach the remote"; }
start

src -X PUT "$EP/bkt" > /dev/null
NOTE="<NotificationConfiguration><QueueConfiguration><Id>all</Id><Queue>arn:objelith:sqs::HOOK:webhook</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>"
src -X PUT "$EP/bkt?notification" -d "$NOTE" > /dev/null 2>&1 && fail "accepted a webhook not added yet"
admin connection-add webhook HOOK endpoint=http://127.0.0.1:$HOOK_PORT/in auth_token=hooktoken > /dev/null || fail "add webhook"
src -X PUT "$EP/bkt?notification" -d "$NOTE" > /dev/null || fail "PUT notification to the added webhook"
echo one | src -T - "$EP/bkt/one" > /dev/null
got "one Bearer hooktoken"
echo "ok: a webhook added at run time gets records"

dst -X PUT "$DST/dst" > /dev/null; dst -X PUT "$DST/cold" > /dev/null
refused OBJELITH_REMOTE_ENDPOINT connection-add tier COLD arn=arn:objelith:s3::FAR:cold
admin connection-add remote FAR endpoint=$DST access_key=dstkey secret_key=dstsecret123 > /dev/null || fail "add remote"
admin connection-add tier COLD arn=arn:objelith:s3::FAR:cold > /dev/null || fail "add tier"
refused "no field nope" connection-add remote FAR2 endpoint=$DST access_key=dstkey nope=1
src -X PUT "$EP/bkt?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
REP="<ReplicationConfiguration><Role>r</Role><Rule><ID>all</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:objelith:s3::FAR:dst</Bucket></Destination></Rule></ReplicationConfiguration>"
src -X PUT "$EP/bkt?replication" -d "$REP" > /dev/null || fail "PUT replication to the added remote"
LC="<LifecycleConfiguration><Rule><ID>cold</ID><Status>Enabled</Status><Filter><Prefix>old/</Prefix></Filter><Transition><Days>30</Days><StorageClass>COLD</StorageClass></Transition></Rule></LifecycleConfiguration>"
src -X PUT "$EP/bkt?lifecycle" -d "$LC" > /dev/null || fail "PUT lifecycle to the added tier"
echo two | src -T - "$EP/bkt/two" > /dev/null
arrived two
CONFIG=$(admin config)
echo "$CONFIG" | jq -e '.remotes[] | select(.id == "FAR" and .from == "admin")' > /dev/null || fail "config does not list the added remote: $CONFIG"
echo "$CONFIG" | jq -e '.tiers[] | select(.class == "COLD" and .from == "admin")' > /dev/null || fail "config does not list the added tier"
echo "$CONFIG" | jq -e '.targets[] | select(.id == "FIXED" and .from == "environment")' > /dev/null || fail "config does not list the environment's webhook"
echo "$CONFIG" | jq -e '.settings[] | select(.name == "OBJELITH_REMOTE_SECRET_KEY_FAR" and .value == "(set)")' > /dev/null || fail "config shows the remote's secret"
echo "ok: a remote and tier added at run time get replicas and lifecycle rules; config shows where each comes from, secrets hidden"

admin connection-add remote FAR endpoint=$DST access_key=dstkey > /dev/null || fail "change a remote without its secret"
admin config | jq -e '.settings[] | select(.name == "OBJELITH_REMOTE_SECRET_KEY_FAR")' > /dev/null || fail "a change without the secret dropped it"
src "$EP/_admin/v1/connections/remote/FAR/buckets" | jq -e 'index("cold") != null and index("dst") != null' > /dev/null || fail "the remote's buckets are not listed"
echo "ok: a change keeps the fields it leaves out; a remote's buckets are listed"

refused "set by the environment" connection-rm webhook FIXED
refused "set by the environment" connection-add webhook FIXED endpoint=http://127.0.0.1:1/other
refused OBJELITH_TIER_COLD connection-rm remote FAR
echo "ok: the environment's settings and remotes in use can't be changed"

kill -9 $SERVER; wait $SERVER 2>/dev/null; start
echo three | src -T - "$EP/bkt/three" > /dev/null
got "three Bearer hooktoken"
arrived three
echo "ok: after a restart the added webhook and remote still work"

admin connection-rm tier COLD > /dev/null || fail "remove tier"
src -X PUT "$EP/bkt?lifecycle" -d "$LC" > /dev/null 2>&1 && fail "accepted a removed tier"
admin connection-rm webhook HOOK > /dev/null || fail "remove webhook"
refused "No webhook HOOK" connection-rm webhook HOOK
admin config | jq -e '[.targets[].id] == ["FIXED"] and (.tiers | length) == 0' > /dev/null || fail "config still lists removed connections"
echo "ok: removed connections are gone"

# General settings: the region applies at once and survives a restart; bad values are refused.
location() { src "$EP/bkt?location" | sed -n 's/.*<LocationConstraint[^>]*>\([^<]*\)<.*/\1/p'; }
admin set OBJELITH_REGION eu-test-1 > /dev/null || fail "set the region"
[ "$(location)" = eu-test-1 ] || fail "the region did not apply: $(location)"
refused "not a positive number" set OBJELITH_SCRUB_MIBPS fast
refused "not a setting the admin API changes" set OBJELITH_PARITY 2
admin config | jq -e '.general[] | select(.name == "OBJELITH_REGION") | .value == "eu-test-1" and .from == "admin" and .live' > /dev/null || fail "config does not show the region"
kill -9 $SERVER; wait $SERVER 2>/dev/null; start
[ "$(location)" = eu-test-1 ] || fail "the region did not survive a restart: $(location)"
admin unset OBJELITH_REGION > /dev/null || fail "unset the region"
[ -z "$(location)" ] || fail "the region did not go back to the default: $(location)"
echo "ok: a general setting applies at once, survives a restart and goes back to its default"


# Settings export with their secrets, and import, which replaces them.
admin connection-add remote BACKUP endpoint=$DST access_key=dstkey secret_key=dstsecret123 > /dev/null || fail "add a remote to export"
admin config-export > "$WORK/settings.json" || fail "export: $(cat "$WORK/settings.json")"
jq -e '.OBJELITH_REMOTE_SECRET_KEY_BACKUP == "dstsecret123"' "$WORK/settings.json" > /dev/null || fail "the export lacks the remote's secret: $(cat "$WORK/settings.json")"
echo '{"OBJELITH_SCRUB_MIBPS": "7"}' > "$WORK/one.json"
admin config-import "$WORK/one.json" > /dev/null || fail "import one setting"
[ "$(admin config-export | jq -c .)" = '{"OBJELITH_SCRUB_MIBPS":"7"}' ] || fail "an import did not replace the settings: $(admin config-export)"
admin config-import "$WORK/settings.json" > /dev/null || fail "import the export back"
[ "$(admin config-export | jq -S -c .)" = "$(jq -S -c . "$WORK/settings.json")" ] || fail "the export did not come back whole"
echo '{"OBJELITH_SECRET_KEY": "x"}' > "$WORK/bad.json"
refused "not a setting" config-import "$WORK/bad.json"
echo '{"OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_FIXED": "http://127.0.0.1:1/x"}' > "$WORK/env.json"
refused "environment sets" config-import "$WORK/env.json"
echo '{"OBJELITH_TIER_X": "arn:objelith:s3::NOPE:b"}' > "$WORK/broken.json"
refused "must be arn" config-import "$WORK/broken.json"
[ "$(admin config-export | jq -S -c .)" = "$(jq -S -c . "$WORK/settings.json")" ] || fail "a refused import changed the settings"
echo "ok: an export holds the secrets, an import replaces the settings, a bad one changes nothing"

# Single sign-on turned on and off at run time: STS answers "off" only while no issuer is set.
sts() { curl -s -X POST -H 'Content-Type: application/x-www-form-urlencoded' --data 'Action=AssumeRoleWithWebIdentity&Version=2011-06-15&WebIdentityToken=x' "$EP/"; }
grep -q "Single sign-on is off" <<< "$(sts)" || fail "STS with SSO off: $(sts)"
refused "OBJELITH_OIDC_CLIENT_ID" set OBJELITH_OIDC_ISSUER http://127.0.0.1:1
admin set OBJELITH_OIDC_CLIENT_ID objelith > /dev/null && admin set OBJELITH_OIDC_ISSUER http://127.0.0.1:1 > /dev/null || fail "turn SSO on"
grep -q "Single sign-on is off" <<< "$(sts)" && fail "SSO is still off after setting an issuer"
admin unset OBJELITH_OIDC_ISSUER > /dev/null || fail "turn SSO off"
grep -q "Single sign-on is off" <<< "$(sts)" || fail "SSO is still on after removing the issuer: $(sts)"
echo "ok: single sign-on turns on and off at run time"
