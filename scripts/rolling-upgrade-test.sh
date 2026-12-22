#!/usr/bin/env bash
# Upgrades a three-node cluster from an older build to this one, a node at a time. With one node
# upgraded, writes, deletes and replicas from another server through it reach the old nodes, and
# every node stays ready. Once all are upgraded, replicas keep the time of their original.
#   scripts/rolling-upgrade-test.sh [REF]      builds REF, the release 1.0.2 by default
#   OLD_BIN=/path/to/objelith scripts/rolling-upgrade-test.sh
set -uo pipefail
ROOT=$(realpath "$(dirname "$0")/..")
BIN=$ROOT/target/release/objelith
BASE=${PORT:-9700}
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; git -C "$ROOT" worktree remove --force "$WORK/old" 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123
# Nothing listens there, so events stay queued.
export OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_DOWN=http://127.0.0.1:1/
LIST=$(for n in 1 2 3; do for d in 1 2; do printf 'http://127.0.0.1:%s%s/n%s/d%s ' $((BASE + n)) "$WORK" $n $d; done; done)
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 6 "$WORK"/n*.log | cut -c1-300; exit 1; }
s3() { curl -sS -m 20 --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
expect() { local want=$1 what=$2 got; shift 2; got=$(s3 -o /dev/null -w '%{http_code}' "$@"); [ "$got" = "$want" ] || fail "$what: got $got, want $want"; }
start() { # node binary
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  OBJELITH_LISTEN=127.0.0.1:$((BASE + $1)) "$2" $LIST >> "$WORK/n$1.log" 2>&1 & PIDS[$1]=$!
}
ready() {
  for n in 1 2 3; do
    for _ in $(seq 150); do [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$(ep $n)/_health")" = 200 ] && continue 2; sleep 0.1; done
    fail "node $n is not ready $1: $(curl -s -m 2 "$(ep $n)/_health")"
  done
}
upgrade() { kill "${PIDS[$1]}"; wait "${PIDS[$1]}" 2>/dev/null; start "$1" "$BIN"; ready "after node $1 was upgraded"; }
replica() { s3 -o /dev/null -w '%{http_code}' -H "x-objelith-replica: 1577836800000;$ETAG" -T "$WORK/body" "$1"; }
queued() { for n in 1 2 3; do curl -s "$(ep $n)/_metrics" | sed -n 's/^objelith_events_queued //p'; done | sort -u | xargs; }
modified() { s3 -I "$1" | tr -d '\r' | sed -n 's/^last-modified: //Ip'; }

if [ -z "${OLD_BIN:-}" ]; then
  git -C "$ROOT" worktree add --detach "$WORK/old" "${1:-v1.0.2}" > /dev/null 2>&1 || fail "check out ${1:-v1.0.2}"
  (cd "$WORK/old" && CARGO_TARGET_DIR=${UPGRADE_TARGET:-/var/tmp/objelith-upgrade-target} cargo build --release -q) || fail "build ${1:-v1.0.2}"
  OLD_BIN=${UPGRADE_TARGET:-/var/tmp/objelith-upgrade-target}/release/objelith
fi
head -c 300000 /dev/urandom > "$WORK/body"; ETAG=$(md5sum < "$WORK/body" | cut -d' ' -f1)
for n in 1 2 3; do start $n "$OLD_BIN"; done
ready "at first"
expect 200 "create bucket" -X PUT "$(ep 1)/bkt"
expect 200 "versioning" -X PUT "$(ep 1)/bkt?versioning" -d '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>'
expect 200 "notifications" -X PUT "$(ep 1)/bkt?notification" -d '<NotificationConfiguration><QueueConfiguration><Id>i</Id><Queue>arn:objelith:sqs::DOWN:webhook</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event></QueueConfiguration></NotificationConfiguration>'
expect 200 "PUT old" -T "$WORK/body" "$(ep 1)/bkt/old"

for up in 1 2; do
  upgrade $up
  expect 200 "PUT through upgraded node $up" -T "$WORK/body" "$(ep $up)/bkt/new$up"
  expect 204 "DELETE through upgraded node $up" -X DELETE "$(ep $up)/bkt/new$up"
  expect 204 "DELETE of a missing key through upgraded node $up" -X DELETE -H 'If-Match: "0"' "$(ep $up)/bkt/none"
  for i in 1 2 3; do [ "$(replica "$(ep $up)/bkt/replica$up")" = 200 ] || fail "replica $i through upgraded node $up"; done
  sleep 6 # longer than the leader waits before it asks the nodes again
  [ "$(replica "$(ep $up)/bkt/replica$up")" = 200 ] || fail "a later replica through upgraded node $up"
  ready "after replicas through upgraded node $up"
  for _ in $(seq 50); do [[ "$(queued)" == *" "* ]] || break; sleep 0.1; done
  [[ "$(queued)" == *" "* ]] && fail "the nodes hold different numbers of events: $(queued)"
  for n in 1 2 3; do [ "$(s3 "$(ep $n)/bkt/replica$up" | md5sum | cut -d' ' -f1)" = "$ETAG" ] || fail "node $n reads replica$up wrong"; done
done
echo "ok: with one node upgraded, then two, writes and replicas through them reach every node, which queue the same events"

upgrade 3
for _ in $(seq 200); do
  replica "$(ep 1)/bkt/dated" > /dev/null
  [ "$(modified "$(ep 2)/bkt/dated")" = "Wed, 01 Jan 2020 00:00:00 GMT" ] && break
  sleep 0.1
done
for n in 1 2 3; do
  [ "$(modified "$(ep $n)/bkt/dated")" = "Wed, 01 Jan 2020 00:00:00 GMT" ] || fail "node $n gives a replica the time $(modified "$(ep $n)/bkt/dated"), not its original's"
  [ "$(s3 "$(ep $n)/bkt/old" | md5sum | cut -d' ' -f1)" = "$ETAG" ] || fail "node $n reads old wrong after the upgrade"
done
rg -q "offline" "$WORK"/n*.log && fail "a node took a disk offline: $(rg offline "$WORK"/n*.log | head -2)"
echo "ok: with every node upgraded, replicas keep the time of their original"
