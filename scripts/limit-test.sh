#!/usr/bin/env bash
# The request limit: with OBJELITH_MAX_REQUESTS=2, two slow downloads hold both turns until their
# bodies end, so a third request waits OBJELITH_MAX_REQUESTS_WAIT_MS and gets 503 SlowDown,
# while admin requests still get through. Once the downloads end, requests pass again. A download
# under way when the server is told to stop finishes.
# Then rate limits: a bucket's and an access key's, each in requests per second, with a
# Retry-After on the requests they slow. Reads, writes and listings are limited apart, as are
# bytes uploaded and downloaded, which leave a debt to wait out. Default limits apply to buckets
# without their own and to each client address that does not sign.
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
grep -q "^objelith_requests_throttled_total 1$" <<< "$(curl -s "$EP/_metrics")" || fail "throttled count: $(curl -s "$EP/_metrics" | grep throttled)"
echo "ok: turns come back when bodies end; objelith_requests_throttled_total 1"

s3 -o "$WORK/last" --limit-rate 16M "$EP/bkt/obj" & GET=$!
sleep 0.5; kill $SERVER; wait $SERVER 2>/dev/null
wait $GET && cmp -s "$WORK/obj" "$WORK/last" || fail "a stop cut a download off"
echo "ok: a server told to stop finishes a download first"
unset OBJELITH_MAX_REQUESTS
"$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
burst() {
  local url=$1 user=$2 pids=; shift 2; : > "$WORK/codes"
  for _ in $(seq 20); do curl -s -o /dev/null -w '%{http_code}\n' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$user" "$@" "$url" >> "$WORK/codes" & pids="$pids $!"; done
  wait $pids
  echo "$(grep -cE '^20[04]$' "$WORK/codes") passed, $(grep -c 503 "$WORK/codes") slowed"
}
s3 -o /dev/null -X PUT "$EP/other" || fail "create bucket"
s3 -sf -o /dev/null -X PUT "$EP/_admin/v1/buckets/bkt/rate" -d '{"rate": 5}' || fail "set bucket rate"
got=$(burst "$EP/bkt?list-type=2" "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY")
grep -qE "^[5-7] passed, 1[3-5] slowed$" <<< "$got" || fail "bucket burst: $got"
s3 -s -o /dev/null -D "$WORK/slowed" "$EP/bkt?list-type=2"
grep -q "^HTTP/1.1 503" "$WORK/slowed" && grep -qi "^retry-after: 1" "$WORK/slowed" || fail "a slowed request has no Retry-After: $(cat "$WORK/slowed")"
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/other?list-type=2")" = 200 ] || fail "another bucket was limited"
echo "ok: a bucket limited to 5 requests a second: $got, told when to retry; other buckets pass"
sleep 1
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/bkt?list-type=2")" = 200 ] || fail "no turn after a second"
s3 -sf -o /dev/null -X PUT "$EP/_admin/v1/buckets/bkt/rate" -d '{"rate": null}' || fail "remove bucket rate"
got=$(burst "$EP/bkt?list-type=2" "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY")
[ "$got" = "20 passed, 0 slowed" ] || fail "after removing the limit: $got"
echo "ok: turns come back; removing the limit lets every request through"

s3 -sf -o /dev/null -X PUT "$EP/_admin/v1/users/app" -d '{"access_key": "appkey", "secret_key": "appsecret1", "policies": ["readwrite"], "create": true}' || fail "add user"
"$BIN" admin rate user app 5 > /dev/null || fail "admin rate user"
grep -q '"rate":5' <<< "$(s3 -sf "$EP/_admin/v1/users")" || fail "rate not listed"
key=$(burst "$EP/other?list-type=2" "appkey:appsecret1")
grep -qE "^[5-7] passed, 1[3-5] slowed$" <<< "$key" || fail "key burst: $key"
got=$(burst "$EP/other?list-type=2" "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY")
[ "$got" = "20 passed, 0 slowed" ] || fail "root was limited with app: $got"
grep -q "^objelith_requests_rate_limited_total [2-3][0-9]$" <<< "$(curl -s "$EP/_metrics")" || fail "rate limited count: $(curl -s "$EP/_metrics" | grep rate_limited)"
echo "ok: an access key limited to 5 requests a second: $key; other keys pass; the metric counts both"

ROOT="$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY"
head -c 300000 /dev/urandom > "$WORK/small"
s3 -sf -o /dev/null -T "$WORK/small" "$EP/other/small" || fail "PUT small"
"$BIN" admin rate bucket other none reads=5 writes=50 lists=3 deletes=2 > /dev/null || fail "admin rate bucket with limits"
grep -q '"limits":{"deletes":2,"lists":3,"read_bytes":null,"reads":5,"write_bytes":null,"writes":50}' <<< "$("$BIN" admin usage | tr -d ' \n')" || fail "limits not listed: $("$BIN" admin usage)"
reads=$(burst "$EP/other/small" "$ROOT")
grep -qE "^[5-7] passed, 1[3-5] slowed$" <<< "$reads" || fail "read burst: $reads"
writes=$(burst "$EP/other/w" "$ROOT" -X PUT -d x)
[ "$writes" = "20 passed, 0 slowed" ] || fail "writes were limited with reads: $writes"
sleep 1.2
lists=$(burst "$EP/other?list-type=2" "$ROOT")
grep -qE "^[3-4] passed, 1[6-7] slowed$" <<< "$lists" || fail "list burst: $lists"
deletes=$(burst "$EP/other/w" "$ROOT" -X DELETE)
grep -qE "^[2-3] passed, 1[7-8] slowed$" <<< "$deletes" || fail "delete burst: $deletes"
echo "ok: a bucket limited to 5 reads, 50 writes, 3 listings and 2 deletes a second: reads $reads, writes $writes, listings $lists, deletes $deletes"

"$BIN" admin rate bucket other none read-bytes=100000 write-bytes=100000 > /dev/null || fail "admin rate bucket bytes"
[ "$(s3 -o /dev/null -w '%{http_code}' -T "$WORK/small" "$EP/other/up1")" = 200 ] || fail "the first 300 KB upload"
s3 -o /dev/null -D "$WORK/up" -T "$WORK/small" "$EP/other/up2"
grep -q "^HTTP/1.1 503" "$WORK/up" && grep -qiE "^retry-after: [23]" "$WORK/up" || fail "the second upload: $(cat "$WORK/up")"
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/other/small")" = 200 ] || fail "a download while uploads wait"
s3 -o /dev/null -D "$WORK/down" "$EP/other/small"
grep -q "^HTTP/1.1 503" "$WORK/down" && grep -qiE "^retry-after: [23]" "$WORK/down" || fail "the second download: $(cat "$WORK/down")"
sleep 3.2
[ "$(s3 -o /dev/null -w '%{http_code}' "$EP/other/small")" = 200 ] || fail "a download after the debt is paid"
echo "ok: at 100 KB a second each way, a 300 KB upload and download each pass, then the next waits $(grep -i retry-after "$WORK/up" | tr -dc 0-9) s"

"$BIN" admin rate bucket other none > /dev/null || fail "remove the bucket's limits"
"$BIN" admin set OBJELITH_RATE_BUCKET 5 > /dev/null || fail "set OBJELITH_RATE_BUCKET"
got=$(burst "$EP/other?list-type=2" "$ROOT")
grep -qE "^[5-7] passed, 1[3-5] slowed$" <<< "$got" || fail "bucket default: $got"
"$BIN" admin unset OBJELITH_RATE_BUCKET > /dev/null || fail "unset OBJELITH_RATE_BUCKET"
"$BIN" admin set OBJELITH_RATE_ANONYMOUS 3 > /dev/null || fail "set OBJELITH_RATE_ANONYMOUS"
: > "$WORK/codes"; pids=
for _ in $(seq 20); do curl -s -o /dev/null -w '%{http_code}\n' "$EP/other/small" >> "$WORK/codes" & pids="$pids $!"; done; wait $pids
anon="$(grep -c 403 "$WORK/codes") denied, $(grep -c 503 "$WORK/codes") slowed"
grep -qE "^[3-4] denied, 1[6-7] slowed$" <<< "$anon" || fail "anonymous burst: $anon"
[ "$(burst "$EP/other?list-type=2" "$ROOT")" = "20 passed, 0 slowed" ] || fail "signed requests were limited with anonymous ones"
echo "ok: defaults: 5 a second for a bucket without its own limit ($got); 3 for an unsigned client ($anon), not signed ones"

kill $SERVER; wait $SERVER 2>/dev/null; SERVER=
LIST=$(for n in 1 2 3; do printf 'http://127.0.0.1:%s%s/n%s ' $((PORT + 10 + n)) "$WORK" $n; done)
for n in 1 2 3; do
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  OBJELITH_LISTEN=127.0.0.1:$((PORT + 10 + n)) "$BIN" $LIST >> "$WORK/server.log" 2>&1 & SERVER="$SERVER $!"
done
node() { echo "http://127.0.0.1:$((PORT + 10 + $1))"; }
for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$(node 1)/_health")" = 200 ] && break; sleep 0.1; done
s3 -sf -o /dev/null -X PUT "$(node 1)/bkt" && s3 -sf -o /dev/null -T "$WORK/small" "$(node 1)/bkt/small" || fail "cluster bucket"
OBJELITH_ENDPOINT=$(node 2) "$BIN" admin rate bucket bkt none reads=10 > /dev/null || fail "cluster bucket limit"
load() { # seconds node...: 4 clients a node for that long; prints the reads that passed
  local until=$(($(date +%s%N) + $1 * 1000000000)) pids=; shift; : > "$WORK/codes"
  for n in "$@"; do for _ in 1 2 3 4; do
    (while [ "$(date +%s%N)" -lt $until ]; do s3 -s -o /dev/null -w '%{http_code}\n' "$(node "$n")/bkt/small"; done >> "$WORK/codes") & pids="$pids $!"
  done; done
  wait $pids; grep -c '^200$' "$WORK/codes"
}
sleep 1.2
spread=$(load 4 1 2 3)
[ "$spread" -ge 40 ] && [ "$spread" -le 90 ] || fail "10 reads a second over 3 nodes for 4 s let $spread through"
sleep 1.2
one=$(load 4 3)
[ "$one" -ge 45 ] && [ "$one" -le 55 ] || fail "10 reads a second through one node for 4 s let $one through"
echo "ok: 3 nodes hold a bucket to 10 reads a second together: $spread passed in 4 s with clients on every node, $one with all on one node"
