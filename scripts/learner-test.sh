#!/usr/bin/env bash
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9900}
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
KEPT_LOG_MIB=1 SEND_WINDOW=256 QUEUED_MESSAGES_DRAIN_SECS=15
MISSED_WRITES=$((SEND_WINDOW + 144))
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_RAFT_KEEP_MIB=$KEPT_LOG_MIB OBJELITH_VOTERS=3
LIST=(); for n in 1 2 3 4; do LIST+=("http://127.0.0.1:$((BASE + n))$WORK/n$n/d1"); done
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 5 "$WORK"/n*.log; exit 1; }
s3() { curl -sS -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$@"; }
start() {
  local node=$1
  OBJELITH_LISTEN=127.0.0.1:$((BASE + node)) "$BIN" "${LIST[@]}" >> "$WORK/n$node.log" 2>&1 & PIDS[node]=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$(ep "$node")" && return; sleep 0.1; done
  fail "node $node did not start"
}
for n in 1 2 3 4; do start $n; done
for _ in $(seq 50); do [ "$(s3 -X PUT "$(ep 1)/bkt")" = 200 ] && break; sleep 0.2; done

kill -9 "${PIDS[4]}"; wait "${PIDS[4]}" 2>/dev/null
head -c 10000 /dev/urandom > "$WORK/obj"
for i in $(seq "$MISSED_WRITES"); do [ "$(s3 -T "$WORK/obj" "$(ep 1)/bkt/k$i")" = 200 ] || fail "PUT k$i"; done
sleep "$QUEUED_MESSAGES_DRAIN_SECS"
start 4
for _ in $(seq 150); do [ "$(s3 "$(ep 4)/bkt/k$MISSED_WRITES" 2>/dev/null)" = 200 ] && break; sleep 0.2; done
[ "$(s3 "$(ep 4)/bkt/k$MISSED_WRITES")" = 200 ] || fail "the learner did not catch up"
grep -q "installed the metadata snapshot" "$WORK/n4.log" || fail "the learner caught up without a snapshot"
echo "ok: a learner that missed $MISSED_WRITES writes catches up through a snapshot"

kill -9 "${PIDS[@]}"; wait 2>/dev/null; rm -rf "$WORK"/n?
export OBJELITH_VOTERS=1
for n in 1 2 3 4; do start $n; done
for _ in $(seq 50); do [ "$(s3 -X PUT "$(ep 1)/bkt")" = 200 ] && break; sleep 0.2; done
kill -9 "${PIDS[@]:2}"; wait "${PIDS[@]:2}" 2>/dev/null
for i in $(seq "$MISSED_WRITES"); do [ "$(s3 -T "$WORK/obj" "$(ep 1)/bkt/k$i")" = 200 ] || fail "PUT k$i with one voter"; done
sleep 3
[ "$(s3 "$(ep 1)/bkt/k1")" = 200 ] || fail "the only voter does not serve reads while every learner needs a snapshot"
echo "ok: the only voter serves reads while every learner needs a snapshot"
