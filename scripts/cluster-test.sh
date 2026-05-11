#!/usr/bin/env bash
# Remote disks: three nodes with two disks each, started with the same endpoint list. Node 1
# serves S3 and spreads shards over all six disks. Objects read back while a node is down,
# writes go on without it, and reads heal the shards it missed once it's back. Requests
# without the node key are refused.
#   scripts/cluster-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9800}; EP=http://127.0.0.1:$((BASE + 1))
WORK=$(mktemp -d); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123
LIST="http://127.0.0.1:$((BASE + 1))$WORK/n1/d{1...2} http://127.0.0.1:$((BASE + 2))$WORK/n2/d{1...2} http://127.0.0.1:$((BASE + 3))$WORK/n3/d{1...2}"
fail() { echo "FAIL: $*"; tail -n 5 "$WORK"/n*.log; exit 1; }
s3() { curl -sS -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$@"; }
expect() { [ "$1" = "$2" ] || fail "$3: got $2, want $1"; }
start() { # node
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  OBJELITH_LISTEN=127.0.0.1:$((BASE + $1)) "$BIN" $LIST >> "$WORK/n$1.log" 2>&1 & PIDS[$1]=$!
  for _ in $(seq 50); do curl -s -o /dev/null "http://127.0.0.1:$((BASE + $1))" && return; sleep 0.1; done
  fail "node $1 did not start"
}
same() { # key file
  curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -o "$WORK/got" "$EP/bkt/$1" && cmp -s "$WORK/got" "$2"
}
shards() { # node: shard files on its disks
  fd -t f . "$WORK/n$1/d1/blobs" "$WORK/n$1/d2/blobs" | wc -l
}
for n in 1 2 3; do start $n; done
head -c 5000000 /dev/urandom > "$WORK/big"; head -c 3000 /dev/urandom > "$WORK/small"

expect 200 "$(s3 -X PUT "$EP/bkt")" "create bucket"
expect 200 "$(s3 -T "$WORK/big" "$EP/bkt/big")" "PUT big"
expect 200 "$(s3 -T "$WORK/small" "$EP/bkt/small")" "PUT small"
same big "$WORK/big" || fail "big reads back wrong"
[ "$(shards 2)" = 2 ] && [ "$(shards 3)" = 2 ] || fail "remote disks hold $(shards 2) and $(shards 3) shards, want 2 each (small is inline)"
echo "ok: shards spread over all three nodes"

code=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$((BASE + 2))/_node/v1/shard?disk=$WORK/n2/d1&id=1" -H "Authorization: Node bad")
expect 403 "$code" "a request with a wrong node key"
echo "ok: a wrong node key is refused"

kill -9 "${PIDS[3]}"; wait "${PIDS[3]}" 2>/dev/null
same big "$WORK/big" || fail "big reads back wrong with node 3 down"
expect 200 "$(s3 -T "$WORK/big" "$EP/bkt/later")" "PUT with node 3 down"
same later "$WORK/big" || fail "later reads back wrong"
echo "ok: reads and writes go on with a node down"

start 3
sleep 11 # node 1 retries an unreachable disk after 10 s
same later "$WORK/big" || fail "later reads back wrong after node 3 returned"
for _ in $(seq 50); do [ "$(shards 3)" = 4 ] && break; sleep 0.2; done
[ "$(shards 3)" = 4 ] || fail "node 3 holds $(shards 3) shards after healing, want 4"
echo "ok: reads heal the shards a node missed"
