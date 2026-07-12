#!/usr/bin/env bash
# Kills objelith with SIGKILL under concurrent writes, restarts it, and checks that every
# acknowledged write survived with the right content. Repeats for several rounds on one data dir.
#   scripts/crash-test.sh [rounds] [seconds per round]
# DISKS=n runs it on a set of n disks (default 1). NODES=n runs a cluster of n nodes with
# DISKS disks each (default 2), writes through every node, kills them all and reads every
# acknowledged write back through another node.
# A process crash keeps the page cache, so this tests replay, not power loss.
set -uo pipefail
ROUNDS=${1:-3}; SECS=${2:-5}
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9300}; EP=http://127.0.0.1:$PORT
NODES=${NODES:-1}
WORK=$(mktemp -d); SERVERS=(); trap 'kill -9 "${SERVERS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
DATA=()
if [ "$NODES" = 1 ]; then
  for d in $(seq "${DISKS:-1}"); do DATA+=("$WORK/data$d"); done
else
  # One pool: a single argument listing every node's disks.
  DATA=("$(for n in $(seq "$NODES"); do printf 'http://127.0.0.1:%s%s/n%s/d{1...%s} ' $((PORT + n - 1)) "$WORK" "$n" "${DISKS:-2}"; done)")
fi
export OBJELITH_ACCESS_KEY=crashkey OBJELITH_SECRET_KEY=crashsecret
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
ep() { echo "http://127.0.0.1:$((PORT + $1 % NODES))"; }
start() {
  SERVERS=()
  for n in $(seq 0 $((NODES - 1))); do
    OBJELITH_LISTEN=127.0.0.1:$((PORT + n)) "$BIN" "${DATA[@]}" >> "$WORK/server.log" 2>&1 & SERVERS+=($!)
  done
  for n in $(seq 0 $((NODES - 1))); do
    for _ in $(seq 50); do curl -s -o /dev/null "$(ep "$n")" && break; sleep 0.1; done
  done
  # A cluster takes writes once it has a leader.
  for _ in $(seq 100); do { s3 -o /dev/null -X PUT "$EP/crash" || s3 -o /dev/null -I "$EP/crash"; } 2>/dev/null && return; sleep 0.1; done
  echo "server did not start"; cat "$WORK/server.log"; exit 1
}
# Writes unique keys until killed; logs "key md5" only after the server acknowledged the PUT.
writer() {
  local w=$1 i=0
  while :; do
    local f="$WORK/body.$w" key="r$2/w$w/$i"
    # Every 8th object is large enough to be a blob instead of a segment record.
    head -c $(( i % 8 == 0 ? 300000 : 1000 + RANDOM % 4000 )) /dev/urandom > "$f"
    s3 -o /dev/null -T "$f" "$(ep "$w")/crash/$key" 2>/dev/null && echo "$key $(md5sum < "$f" | cut -c1-32) $w" >> "$WORK/acked.$w"
    i=$((i + 1))
  done
}

start
for r in $(seq "$ROUNDS"); do
  pids=(); for w in $(seq 8); do writer "$w" "$r" & pids+=($!); done
  sleep "$SECS"
  kill -9 "${SERVERS[@]}"; wait "${SERVERS[@]}" 2>/dev/null
  kill "${pids[@]}"; wait "${pids[@]}" 2>/dev/null
  start
  total=0; bad=0
  while read -r key sum w; do
    total=$((total + 1))
    # A read the cluster can't serve yet (no leader, no lease) is retried, then reported by status,
    # so a real loss (404, wrong bytes) stands apart from a node that is unavailable.
    for _ in 1 2 3 4 5; do
      code=$(s3 -o "$WORK/got" -w '%{http_code}' "$(ep $((w + 1)))/crash/$key" 2>/dev/null)
      [ "$code" = 200 ] || [ "$code" = 404 ] && break
      sleep 1
    done
    [ "$code" = 200 ] && [ "$(md5sum < "$WORK/got" | cut -c1-32)" = "$sum" ] || { bad=$((bad + 1)); echo "LOST or WRONG ($code): $key"; }
  done < <(cat "$WORK"/acked.*)
  echo "round $r: $total acknowledged writes checked, $bad lost or wrong"
  [ "$bad" -eq 0 ] || { tail -n 5 "$WORK/server.log"; exit 1; }
done
grep "replayed" "$WORK/server.log" || true
