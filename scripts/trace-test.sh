#!/usr/bin/env bash
# The live trace: `objelith admin trace` prints each request as it is answered, from when it
# connects, as JSON lines; a second follower sees the same; neither needs an audit webhook.
#   scripts/trace-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9560}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=; T1=; T2=
trap 'kill -9 $SERVER $T1 $T2 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=tracekey OBJELITH_SECRET_KEY=tracesecret OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ENDPOINT=$EP
s3() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }

"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
s3 -o /dev/null -X PUT "$EP/before" # not traced: nobody follows yet

"$BIN" admin trace > "$WORK/t1" 2> "$WORK/t1.err" & T1=$!
"$BIN" admin trace > "$WORK/t2" 2> "$WORK/t2.err" & T2=$!
sleep 1
s3 -o /dev/null -X PUT "$EP/bkt"
echo hello | s3 -o /dev/null -T - "$EP/bkt/greeting"
s3 -o /dev/null "$EP/bkt/missing"
# Followers see each other's admin requests too; compare the S3 ones.
s3only() { grep -v '"api":"Admin"' "$1"; }
for _ in $(seq 50); do [ "$(s3only "$WORK/t1" | wc -l)" -ge 3 ] && [ "$(s3only "$WORK/t2" | wc -l)" -ge 3 ] && break; sleep 0.1; done
[ "$(s3only "$WORK/t1")" = "$(s3only "$WORK/t2")" ] || fail "followers differ: $(cat "$WORK/t1") / $(cat "$WORK/t2")"
python3 -I - "$WORK/t1" <<'EOF' || fail "trace: $(cat "$WORK/t1" "$WORK/t1.err")"
import json, sys
rs = [r for r in map(json.loads, open(sys.argv[1])) if r["api"] != "Admin"]
got = [(r["api"], r["bucket"], r["object"], r["status"]) for r in rs]
assert got == [("CreateBucket", "bkt", "", 200), ("PutObject", "bkt", "greeting", 200), ("GetObject", "bkt", "missing", 404)], got
assert all(r["accessKey"] == "tracekey" for r in rs)
EOF
echo "ok: two followers each got the 3 requests made while they followed, in order"

kill $T1 $T2; wait $T1 $T2 2>/dev/null; T1=; T2=
s3 -o /dev/null "$EP/bkt/greeting" || fail "GET after the followers left"
echo "ok: requests go on after the followers leave"

# Records name the user a signature proved, count the bytes that went out, and say whether the
# whole body did; open metrics leave out bucket names and disk paths.
head -c 20000000 /dev/urandom | s3 -o /dev/null -T - "$EP/bkt/big"
"$BIN" admin trace > "$WORK/t3" 2> "$WORK/t3.err" & T1=$!
sleep 1
s3 -o /dev/null "$EP/bkt/greeting"
curl -sS -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user "tracekey:wrongsecret" "$EP/bkt/greeting"
s3 "$EP/bkt/big" 2>/dev/null | head -c 1000 > /dev/null
for _ in $(seq 100); do [ "$(s3only "$WORK/t3" | wc -l)" -ge 3 ] && break; sleep 0.1; done
python3 -I - "$WORK/t3" <<'PY' || fail "records: $(cat "$WORK/t3")"
import json, sys
ok, forged, cut = [r for r in map(json.loads, open(sys.argv[1])) if r["api"] != "Admin"][:3]
assert ok["principal"] and ok["responseBytes"] == 6 and ok["complete"], ok
assert forged["status"] == 403 and forged["accessKey"] == "tracekey" and forged["principal"] is None, forged
assert cut["status"] == 200 and not cut["complete"] and cut["responseBytes"] < 20000000, cut
assert cut["timeToLastByteMs"] >= cut["timeToResponseMs"], cut
PY
echo "ok: records carry the proved principal, the bytes sent, and whether the body was whole"
M=$(curl -sS "$EP/_metrics")
echo "$M" | grep -q 'bucket="bkt"' && fail "open metrics name a bucket"
echo "$M" | grep -q "$WORK" && fail "open metrics name a disk path"
echo "$M" | grep -q 'objelith_disk_online{disk="0"} 1' || fail "open metrics lack the disk gauge: $(echo "$M" | grep disk_online)"
grep -q 'bucket="bkt"' <<< "$(s3 "$EP/_admin/v1/metrics")" || fail "root's metrics lack the bucket gauges"
echo "ok: open metrics leave out bucket names and disk paths; root sees them"
