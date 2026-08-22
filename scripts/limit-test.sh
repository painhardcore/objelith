#!/usr/bin/env bash
# The request limit: with OBJELITH_MAX_REQUESTS=2, two slow downloads hold both turns until their
# bodies end, so a third request waits OBJELITH_MAX_REQUESTS_WAIT_MS and gets 503 SlowDown,
# while admin requests still get through. Once the downloads end, requests pass again.
#   scripts/limit-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9540}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=limitkey OBJELITH_SECRET_KEY=limitsecret OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_MAX_REQUESTS=2 OBJELITH_MAX_REQUESTS_WAIT_MS=300
s3() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }

"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
s3 -o /dev/null -X PUT "$EP/bkt" || fail "create bucket"
head -c 40000000 /dev/urandom > "$WORK/obj"
s3 -o /dev/null -T "$WORK/obj" "$EP/bkt/obj" || fail "PUT"

# Two downloads at 8 MB/s take about 5 s each, far more than socket buffers hold.
GETS=; for i in 1 2; do s3 -o "$WORK/got$i" --limit-rate 8M "$EP/bkt/obj" & GETS="$GETS $!"; done
sleep 1
code=$(s3 -o "$WORK/err" -w '%{http_code}' "$EP/bkt?list-type=2")
[ "$code" = 503 ] && grep -q "<Code>SlowDown</Code>" "$WORK/err" || fail "third request: $code $(cat "$WORK/err")"
echo "ok: a third request got 503 SlowDown while two downloads streamed"
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/_admin/v1/usage")" = 200 ] || fail "admin request throttled"
echo "ok: admin requests are not limited"

wait $GETS
cmp -s "$WORK/obj" "$WORK/got1" && cmp -s "$WORK/obj" "$WORK/got2" || fail "downloads differ"
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/bkt?list-type=2")" = 200 ] || fail "request after the downloads"
curl -s "$EP/_metrics" | grep -q "^objelith_requests_throttled_total 1$" || fail "throttled count: $(curl -s "$EP/_metrics" | grep throttled)"
echo "ok: turns come back when bodies end; objelith_requests_throttled_total 1"
