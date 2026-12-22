#!/usr/bin/env bash
# Site replication between two servers that name each other as their site: objects written
# before it was turned on are copied, new buckets and objects go both ways without echoing
# back, a delete marker follows, users added on one site work on the other, users added on
# both sites at once, also in the middle of a sync, are kept on both, a set of policies larger
# than 64 KiB follows, versioning can't be suspended meanwhile, and the newest of two writes made
# on both sites wins on both.
#   scripts/site-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9670}; B_PORT=$((PORT + 1))
A=http://127.0.0.1:$PORT; B=http://127.0.0.1:$B_PORT
WORK=$(mktemp -d); SA=; SB=
trap 'kill -9 $SA $SB 2>/dev/null; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*"; tail -n 5 "$WORK/a.log" "$WORK/b.log"; exit 1; }
up() { for _ in $(seq 50); do curl -s -o /dev/null "$1" && return; sleep 0.1; done; fail "server $1 did not start"; }
start_a() { env "${ENV_A[@]}" "$BIN" "$WORK/a" >> "$WORK/a.log" 2>&1 & SA=$!; up "$A"; }
start_b() { env "${ENV_B[@]}" "$BIN" "$WORK/b" >> "$WORK/b.log" 2>&1 & SB=$!; up "$B"; }
# Each site's environment: its root keys, and the other as remote PEER, with the other's.
ENV_A=(OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=akey OBJELITH_SECRET_KEY=asecret123
  OBJELITH_REMOTE_ENDPOINT_PEER=$B OBJELITH_REMOTE_ACCESS_KEY_PEER=bkey OBJELITH_REMOTE_SECRET_KEY_PEER=bsecret123)
ENV_B=(OBJELITH_LISTEN=127.0.0.1:$B_PORT OBJELITH_ACCESS_KEY=bkey OBJELITH_SECRET_KEY=bsecret123
  OBJELITH_REMOTE_ENDPOINT_PEER=$A OBJELITH_REMOTE_ACCESS_KEY_PEER=akey OBJELITH_REMOTE_SECRET_KEY_PEER=asecret123)
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$1" "${@:2}"; }
a() { s3 akey:asecret123 "$@"; }
b() { s3 bkey:bsecret123 "$@"; }
admin_a() { env "${ENV_A[@]}" "$BIN" admin "$@" 2>&1; }
admin_b() { env "${ENV_B[@]}" "$BIN" admin "$@" 2>&1; }
# Waits up to 15 s for a command to succeed.
soon() { for _ in $(seq 75); do "$@" > /dev/null 2>&1 && return 0; sleep 0.2; done; return 1; }
start_a; start_b

a -X PUT "$A/old" > /dev/null || fail "create bucket old"
echo before | a -T - "$A/old/before" > /dev/null || fail "write before"
admin_a site-set PEER | jq -e '.queued == 1' > /dev/null || fail "site-set did not queue the existing object"
admin_b site-set PEER > /dev/null || fail "site-set on b"
soon b "$B/old/before" || fail "the object written before site replication did not reach b"
grep -q Enabled <<< "$(a "$A/old?versioning")" || fail "site replication did not turn versioning on"
echo "ok: an object written before site replication is copied, and versioning is on"

a -X PUT "$A/froma" > /dev/null || fail "create bucket froma"
echo one | a -T - "$A/froma/k" > /dev/null || fail "write on a"
soon b "$B/froma/k" || fail "a new bucket's object did not reach b"
b -X PUT "$B/fromb" > /dev/null || fail "create bucket fromb"
echo two | b -T - "$B/fromb/k" > /dev/null || fail "write on b"
soon a "$A/fromb/k" || fail "an object written on b did not reach a"
b -X PUT "$B/empty" > /dev/null || fail "create bucket empty"
soon a -I "$A/empty" || fail "an empty bucket did not reach a"
sleep 3
n=$(a "$A/froma?versions" | grep -o "<Version>" | wc -l)
[ "$n" = 1 ] || fail "a write echoed back: froma/k has $n versions on a"
echo "ok: buckets and objects go both ways, and copies are not sent back"

a -X DELETE "$A/froma/k" > /dev/null || fail "delete on a"
soon sh -c "! curl -sf --aws-sigv4 aws:amz:us-east-1:s3 --user bkey:bsecret123 $B/froma/k" || fail "the delete marker did not reach b"
grep -q "<DeleteMarker>" <<< "$(b "$B/froma?versions")" || fail "b has no delete marker"
a -X PUT "$A/froma?versioning" -d '<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>' > /dev/null 2>&1 && fail "suspended versioning under site replication"
echo "ok: a delete marker follows, and versioning can't be suspended"

echo carolsecret1 | admin_a user-add carol carolkey - readonly > /dev/null || fail "add carol on a"
soon s3 carolkey:carolsecret1 "$B/old/before" || fail "carol's key does not work on b"
s3 carolkey:carolsecret1 -X PUT "$B/old/x" -d x > /dev/null 2>&1 && fail "carol wrote on b with readonly"
echo "ok: a user added on one site works on the other, with its policies"

echo dansecret123 | admin_a user-add dan dankey - readonly > /dev/null || fail "add dan on a"
echo evesecret123 | admin_b user-add eve evekey - readonly > /dev/null || fail "add eve on b"
want='["carol","dan","eve","objelith"]'
ids() { "$@" users | jq -c '[.[].id] | sort'; }
both() { [ "$(ids admin_a)" = "$want" ] && [ "$(ids admin_b)" = "$want" ]; }
soon both || fail "users after changes on both sites: a $(ids admin_a), b $(ids admin_b)"
in_step() { for s in admin_a admin_b; do $s site | jq -e '.site == "PEER" and .users_synced and .error == null' > /dev/null || return 1; done; }
soon in_step || fail "status: $(admin_a site) $(admin_b site)"
echo "ok: users added on both sites at once are kept on both"

# The same while the sites keep syncing: an account added in the middle of a sync stays.
burst() { for i in $(seq 60); do echo "secret-$1-$i" | "admin_$1" user-add "$1$i" "key$1$i" - readonly > /dev/null || echo "$1$i" >> "$WORK/refused"; sleep 0.05; done; }
burst a & A_BURST=$!; burst b; wait "$A_BURST"
[ ! -e "$WORK/refused" ] || fail "users refused: $(tr '\n' ' ' < "$WORK/refused")"
want=$({ echo carol; echo dan; echo eve; echo objelith; for i in $(seq 60); do echo "a$i"; echo "b$i"; done; } | jq -Rnc '[inputs] | sort')
soon both || fail "lost on a: $(jq -c --argjson w "$want" '$w - .' <<< "$(ids admin_a)"), on b: $(jq -c --argjson w "$want" '$w - .' <<< "$(ids admin_b)")"
echo "ok: no account is lost when both sites change through several syncs"

echo '[{"id": "fileuser", "access_key": "filekey", "secret_key": "filesecret1", "policies": ["readonly"]}]' > "$WORK/users.json"
kill "$SA"; wait "$SA" 2> /dev/null
OBJELITH_USERS_FILE=$WORK/users.json start_a
echo othersecret1 | admin_b user-add fileuser otherkey - readonly > /dev/null || fail "add fileuser on b"
clash() { admin_b site | jq -e '.error | contains("fileuser")' > /dev/null; }
soon clash || fail "no error for a user that clashes: $(admin_b site)"
s3 filekey:filesecret1 "$A/old/before" > /dev/null || fail "a's own user is locked out"
admin_b user-rm fileuser > /dev/null || fail "remove fileuser on b"
soon in_step || fail "sites are not in step again: $(admin_a site) $(admin_b site)"
echo "ok: a user that clashes with one in the other site's users file is refused there"

# Five policies of 18 KB make a set larger than other admin requests may be.
jq -nc '{Version: "2012-10-17", Statement: [{Effect: "Allow", Action: "s3:GetObject", Resource: [range(400) | "arn:aws:s3:::bucket-\(.)/some/long/prefix/*"]}]}' > "$WORK/large.json"
for n in large1 large2 large3 large4 large5; do admin_a policy-add $n "$WORK/large.json" > /dev/null || fail "add policy $n"; done
has_large() { admin_b policies | grep -q large5; }
soon has_large || fail "large policies did not reach b: $(admin_a site)"
echo "ok: a large set of policies follows"

idle() { "$1" site | jq -e '.waiting == 0 and .parked == 0 and .error == null' > /dev/null; }
drained() { soon idle admin_a && soon idle admin_b || fail "queues do not drain: $(admin_a site) $(admin_b site)"; }
drained
kill "$SB"; wait "$SB" 2> /dev/null
echo older | a -T - "$A/froma/split" > /dev/null || fail "write split on a"
a -X DELETE "$A/fromb/k" > /dev/null || fail "delete fromb/k on a"
kill "$SA"; wait "$SA" 2> /dev/null
start_b
echo newer | b -T - "$B/froma/split" > /dev/null || fail "write split on b"
echo back | b -T - "$B/fromb/k" > /dev/null || fail "write fromb/k on b"
start_a
drained
for k in "froma/split newer" "fromb/k back"; do
  read -r key want <<< "$k"
  [ "$(a "$A/$key") $(b "$B/$key")" = "$want $want" ] || fail "$key: a has $(a "$A/$key"), b has $(b "$B/$key"), want $want"
done
admin_a site-resync > /dev/null || fail "resync"
drained
[ "$(b "$B/froma/split") $(b "$B/froma?versions" | grep -o '<Key>split</Key>' | wc -l)" = "newer 1" ] || fail "a resync added a version of froma/split on b"
echo "ok: with writes to the same key on both sites, both end up with the newest"

admin_a site-off > /dev/null || fail "site-off"
admin_a site | jq -e '.site == null' > /dev/null || fail "site replication still on"
echo "ok: site replication turns off"
