#!/usr/bin/env bash
# Server access logging on three nodes. PutBucketLogging is refused until the target bucket's
# policy lets the logging service write. Requests served by
# two nodes land, within OBJELITH_ACCESS_LOG_SECS, in log objects each node writes into the
# target bucket, as lines of AWS's 26 fields. Records the target's policy no longer allows are
# dropped and counted. Once the configuration is removed, nothing more is logged. With
# OBJELITH_AUDIT_BUCKET set, each node writes its audit records into that bucket as JSON lines.
# `objelith admin logs` on one node shows every node's messages.
#   scripts/logging-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9679} # nodes on BASE+1 to BASE+3
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=logkey OBJELITH_SECRET_KEY=logsecret123 OBJELITH_ACCESS_LOG_SECS=2
export OBJELITH_AUDIT_BUCKET=audit OBJELITH_AUDIT_BUCKET_SECS=2
LIST=$(for n in 1 2 3; do for d in 1 2; do printf 'http://127.0.0.1:%s%s/n%s/d%s ' $((BASE + n)) "$WORK" $n $d; done; done)
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 8 "$WORK"/n*.log; exit 1; }
s3() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user logkey:logsecret123 "$@"; }
code() { s3 -o /dev/null -w '%{http_code}' "$@"; }
expect() { [ "$1" = "$2" ] || fail "$3: got $2, want $1"; }
for n in 1 2 3; do
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  OBJELITH_LISTEN=127.0.0.1:$((BASE + n)) "$BIN" $LIST > "$WORK/n$n.log" 2>&1 & PIDS[$n]=$!
done
for n in 1 2 3; do
  for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$(ep $n)/_health")" = 200 ] && continue 2; sleep 0.1; done
  fail "node $n is not ready"
done
log_keys() { s3 "$(ep 1)/logs?list-type=2&prefix=log/" | grep -o '<Key>[^<]*</Key>' | sed 's:</*Key>::g'; }

for b in audit src logs; do expect 200 "$(code -X PUT "$(ep 1)/$b")" "create $b"; done
enable() { echo "<BucketLoggingStatus><LoggingEnabled><TargetBucket>$1</TargetBucket><TargetPrefix>log/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>"; }
expect 403 "$(code -X PUT "$(ep 1)/src?logging" -d "$(enable logs)")" "logging to a bucket whose policy says nothing"
# The policy AWS documents for log delivery; root's account is its id, objelith.
policy() {
  echo "{\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"logging.s3.amazonaws.com\"},\"Action\":\"s3:PutObject\",\"Resource\":\"arn:aws:s3:::logs/log/*\",
    \"Condition\":{\"ArnLike\":{\"aws:SourceArn\":\"arn:aws:s3:::$1\"},\"StringEquals\":{\"aws:SourceAccount\":\"objelith\"}}}]}"
}
expect 204 "$(code -X PUT "$(ep 1)/logs?policy" -d "$(policy src)")" "the log delivery policy"
expect 200 "$(code -X PUT "$(ep 1)/src?logging" -d "$(enable logs)")" "PutBucketLogging"
grep -q "<TargetBucket>logs</TargetBucket><TargetPrefix>log/</TargetPrefix><TargetObjectKeyFormat><SimplePrefix></SimplePrefix>" <<< "$(s3 "$(ep 2)/src?logging")" ||
  fail "GetBucketLogging on another node: $(s3 "$(ep 2)/src?logging")"
echo "ok: PutBucketLogging needs the target's policy"

echo hello > "$WORK/body"
expect 200 "$(code -T "$WORK/body" "$(ep 1)/src/a")" "PUT on node 1"
expect 403 "$(curl -s -o /dev/null -w '%{http_code}' "$(ep 1)/src/a")" "anonymous GET on node 1"
expect 200 "$(code "$(ep 2)/src/a")" "GET on node 2"
expect 404 "$(code "$(ep 2)/src/missing")" "GET of a missing key on node 2"
for _ in $(seq 100); do [ "$(log_keys | wc -l)" -ge 2 ] && break; sleep 0.1; done
KEYS=$(log_keys)
[ "$(echo "$KEYS" | wc -l)" -ge 2 ] || fail "want a log object from each of two nodes, got: $KEYS"
echo "$KEYS" | grep -vqE '^log/[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9A-F]{16}$' && fail "log object keys: $KEYS"
for k in $KEYS; do s3 "$(ep 3)/logs/$k"; done > "$WORK/records"
python3 -I - "$WORK/records" <<'EOF' || fail "records: $(cat "$WORK/records")"
import shlex, sys
# As AWS's format is read: brackets around the time, quotes around fields with spaces.
records = [shlex.split(line.replace('[', '"').replace(']', '"')) for line in open(sys.argv[1]).read().splitlines()]
assert all(len(f) == 26 for f in records), [len(f) for f in records]
def one(op, key, status):
    found = [f for f in records if f[1] == 'src' and f[6] == op and f[7] == key and f[9] == status]
    assert len(found) == 1, (op, key, status, records)
    return found[0]
put = one('REST.PUT.OBJECT', 'a', '200')
assert put[0] == 'objelith' and put[4] == 'objelith' and put[12] == '6' and put[8].startswith('PUT /src/a HTTP/1.1'), put
assert put[19:23] == ['SigV4', '-', 'AuthHeader', put[22]] and put[22].startswith('127.0.0.1:'), put
get = one('REST.GET.OBJECT', 'a', '200')
assert get[11] == '6' and get[12] == '6' and get[10] == '-', get
assert one('REST.GET.OBJECT', 'missing', '404')[10] == 'NoSuchKey'
anonymous = one('REST.GET.OBJECT', 'a', '403')
assert anonymous[4] == '-' and anonymous[10] == 'AccessDenied' and anonymous[21] == '-', anonymous
assert all(f[3] == '127.0.0.1' and len(f[5]) == 16 for f in records), records
EOF
echo "ok: requests to two nodes logged in AWS's format, a log object per node"

before=$(log_keys | wc -l)
expect 204 "$(code -X PUT "$(ep 1)/logs?policy" -d "$(policy elsewhere)")" "a policy for another source"
for _ in 1 2 3; do code "$(ep 1)/src/a" > /dev/null; done
dropped() { curl -s "$(ep 1)/_metrics" | sed -n 's/^objelith_access_log_dropped_total //p'; }
for _ in $(seq 60); do [ "$(dropped)" -ge 3 ] 2>/dev/null && break; sleep 0.1; done
[ "$(dropped)" -ge 3 ] 2>/dev/null || fail "records the target refused are not counted: $(dropped)"
expect "$before" "$(log_keys | wc -l)" "log objects after the target's policy refused them"
grep -q "dropping server access logs of bucket src" "$WORK/n1.log" || fail "the drop was not logged"
echo "ok: records the target's policy refuses are dropped and counted"

expect 204 "$(code -X PUT "$(ep 1)/logs?policy" -d "$(policy src)")" "the log delivery policy again"
expect 200 "$(code -X PUT "$(ep 1)/src?logging" -d "<BucketLoggingStatus/>")" "removing the configuration"
grep -q "LoggingEnabled" <<< "$(s3 "$(ep 2)/src?logging")" && fail "GetBucketLogging after removal: $(s3 "$(ep 2)/src?logging")"
sleep 4 # the removal itself is logged, as on AWS
before=$(log_keys | wc -l)
for n in 1 2; do code "$(ep $n)/src/a" > /dev/null; done
sleep 4
expect "$before" "$(log_keys | wc -l)" "log objects after logging was turned off"
echo "ok: nothing is logged once the configuration is removed"

for n in 1 2; do code "$(ep $n)/src/audited-$n" > /dev/null; done
audit_keys() { s3 "$(ep 1)/audit?list-type=2" | grep -o '<Key>[^<]*</Key>' | sed 's:</*Key>::g'; }
for _ in $(seq 60); do
  for k in $(audit_keys); do s3 "$(ep 1)/audit/$k"; done > "$WORK/audit"
  grep -q audited-1 "$WORK/audit" && grep -q audited-2 "$WORK/audit" && break
  sleep 0.2
done
grep -qE '^[0-9]{4}/[0-9]{2}/[0-9]{2}/[0-9]{2}/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{6}Z-[0-9a-f]{16}\.ndjson$' <<< "$(audit_keys)" || fail "audit object names: $(audit_keys | head -3)"
python3 -I - "$WORK/audit" <<'EOF' || fail "audit records: $(head -c 600 "$WORK/audit")"
import json, sys
records = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
probes = {r['object']: r for r in records if (r.get('object') or '').startswith('audited-')}
assert set(probes) == {'audited-1', 'audited-2'}, probes
assert all(r['api'] == 'GetObject' and r['bucket'] == 'src' and r['accessKey'] == 'logkey' for r in probes.values()), probes
EOF
grep -q "^objelith_audit_dropped_total 0$" <<< "$(curl -s "$(ep 1)/_metrics")" || fail "audit records dropped"
echo "ok: audit records of requests to two nodes land in the audit bucket as JSON lines"

OBJELITH_ENDPOINT=$(ep 1) timeout 3 "$BIN" admin logs > "$WORK/cluster-logs" 2>&1
for n in 2 3; do
  jq -e --arg node "$(ep $n)" 'select(.node == $node and .level == "info" and (.text | startswith("serving ")))' "$WORK/cluster-logs" > /dev/null || fail "node $n's messages are missing from node 1's logs: $(head -c 400 "$WORK/cluster-logs")"
done
jq -e 'select(.node == null and (.text | startswith("serving ")))' "$WORK/cluster-logs" > /dev/null || fail "node 1's own messages are missing"
echo "ok: one node's logs carry every node's messages, marked with their node"

# A server stopping writes what it gathered, though its intervals are far off.
ONE="http://127.0.0.1:$((BASE + 4))"
start_one() { OBJELITH_LISTEN=127.0.0.1:$((BASE + 4)) OBJELITH_AUDIT_BUCKET_SECS=600 OBJELITH_ACCESS_LOG_SECS=600 "$BIN" "$WORK/one" >> "$WORK/one.log" 2>&1 & PIDS[4]=$!
  for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$ONE/_health")" = 200 ] && return; sleep 0.1; done; fail "the standalone server is not ready"; }
start_one
for b in audit src logs; do expect 200 "$(code -X PUT "$ONE/$b")" "create $b on the standalone server"; done
expect 204 "$(code -X PUT "$ONE/logs?policy" -d "$(policy src)")" "the log delivery policy on the standalone server"
expect 200 "$(code -X PUT "$ONE/src?logging" -d "$(enable logs)")" "logging on the standalone server"
code "$ONE/src/before-stop" > /dev/null
kill -TERM "${PIDS[4]}"
for _ in $(seq 70); do kill -0 "${PIDS[4]}" 2>/dev/null || break; sleep 0.1; done
kill -0 "${PIDS[4]}" 2>/dev/null && fail "the server did not stop within 7 s of SIGTERM"
grep -q "stopping: writing the audit records and access logs gathered" "$WORK/one.log" || fail "the stop was not logged"
start_one
keys() { s3 "$ONE/$1?list-type=2" | grep -o '<Key>[^<]*</Key>' | sed 's:</*Key>::g'; }
found=; for k in $(keys audit); do grep -q '"object":"before-stop"' <<< "$(s3 "$ONE/audit/$k")" && found=1; done
[ -n "$found" ] || fail "the audit record gathered before the stop was not written"
found=; for k in $(keys logs); do grep -q "before-stop" <<< "$(s3 "$ONE/logs/$k")" && found=1; done
[ -n "$found" ] || fail "the access log gathered before the stop was not delivered"
echo "ok: on SIGTERM a server writes the audit records and access logs it gathered, then exits"
echo "PASS"
