#!/usr/bin/env bash
# Kills objelith with SIGKILL under concurrent writes, restarts it, and checks that every
# acknowledged write survived with the right content. Repeats for several rounds on one data dir.
#   scripts/crash-test.sh [rounds] [seconds per round]
# DISKS=n runs it on a set of n disks (default 1).
# A process crash keeps the page cache, so this tests replay, not power loss.
set -uo pipefail
ROUNDS=${1:-3}; SECS=${2:-5}
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9300}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
DATA=(); for d in $(seq "${DISKS:-1}"); do DATA+=("$WORK/data$d"); done
export OBJELITH_ACCESS_KEY=crashkey OBJELITH_SECRET_KEY=crashsecret OBJELITH_LISTEN=127.0.0.1:$PORT
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
start() {
  "$BIN" "${DATA[@]}" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  echo "server did not start"; cat "$WORK/server.log"; exit 1
}
# Writes unique keys until killed; logs "key md5" only after the server acknowledged the PUT.
writer() {
  local w=$1 i=0
  while :; do
    local f="$WORK/body.$w" key="r$2/w$w/$i"
    # Every 8th object is large enough to be a blob instead of a segment record.
    head -c $(( i % 8 == 0 ? 300000 : 1000 + RANDOM % 4000 )) /dev/urandom > "$f"
    s3 -o /dev/null -T "$f" "$EP/crash/$key" 2>/dev/null && echo "$key $(md5sum < "$f" | cut -c1-32)" >> "$WORK/acked.$w"
    i=$((i + 1))
  done
}

start
s3 -X PUT "$EP/crash" >/dev/null
for r in $(seq "$ROUNDS"); do
  pids=(); for w in $(seq 8); do writer "$w" "$r" & pids+=($!); done
  sleep "$SECS"
  kill -9 $SERVER; wait $SERVER 2>/dev/null
  kill "${pids[@]}"; wait "${pids[@]}" 2>/dev/null
  start
  total=0; bad=0
  while read -r key sum; do
    total=$((total + 1))
    [ "$(s3 "$EP/crash/$key" 2>/dev/null | md5sum | cut -c1-32)" = "$sum" ] || { bad=$((bad + 1)); echo "LOST or WRONG: $key"; }
  done < <(cat "$WORK"/acked.*)
  echo "round $r: $total acknowledged writes checked, $bad lost or wrong"
  [ "$bad" -eq 0 ] || { tail -5 "$WORK/server.log"; exit 1; }
done
grep "replayed" "$WORK/server.log" || true
