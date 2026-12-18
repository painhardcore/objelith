#!/usr/bin/env bash
# Scrub pacing on a 4-disk set: writes about 40 MiB, then checks that a scrub with
# OBJELITH_SCRUB_MIBPS=8 takes at least 80% of the time its reads need at 8 MiB/s, and that a
# scrub with a limit it never reaches is much faster.
#   scripts/scrub-pace-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9495}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=scrubkey OBJELITH_SECRET_KEY=scrubsecret OBJELITH_LISTEN=127.0.0.1:$PORT
DISKS=("$WORK"/d{0..3})
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -20 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "${DISKS[@]}" > "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
stop() { kill -9 $SERVER; wait $SERVER 2>/dev/null; }
# Starts with OBJELITH_SCRUB_MIBPS=$1 and waits for the first scrub (after 3.6 s); sets MIB and
# SECS to the shards it read and the time it took, from its summary line.
scrub() {
  OBJELITH_SCRUB_HOURS=0.001 OBJELITH_SCRUB_MIBPS=$1 start
  for _ in $(seq 600); do grep -q "objelith: scrubbed" "$WORK/server.log" && break; sleep 0.1; done
  local line; line=$(grep -m1 "objelith: scrubbed" "$WORK/server.log") || fail "no scrub at $1 MiB/s"
  echo "$line"
  grep -Eq "scrubbed [0-9]+ blobs, rebuilt 0 shards, 0 blobs beyond repair, read [0-9.]+ MiB in [0-9.]+ s" <<< "$line" || fail "unexpected summary"
  stop
  read -r MIB SECS < <(sed -E 's/.* read ([0-9.]+) MiB in ([0-9.]+) s .*/\1 \2/' <<< "$line")
}

start
s3 -X PUT "$EP/bkt" > /dev/null
head -c $((4 << 20)) /dev/urandom > "$WORK/body"
for i in $(seq 10); do s3 -o /dev/null -T "$WORK/body" "$EP/bkt/obj$i" || fail "PUT obj$i"; done
stop

# 40 MiB of objects are about 80 MiB of shards with 2 data + 2 parity: about 10 s at 8 MiB/s.
scrub 8
paced=$SECS
awk -v m="$MIB" -v s="$paced" 'BEGIN { exit !(m >= 40 && s >= m / 8 * 0.8) }' || fail "a scrub of $MIB MiB at 8 MiB/s took $paced s"
echo "ok: paced at 8 MiB/s, $MIB MiB took $paced s"

scrub 100000
awk -v p="$paced" -v f="$SECS" 'BEGIN { exit !(f * 4 < p) }' || fail "a scrub at 100000 MiB/s took $SECS s, a paced one $paced s"
echo "ok: at 100000 MiB/s, the same scrub took $SECS s"
