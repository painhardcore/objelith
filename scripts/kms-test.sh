#!/usr/bin/env bash
# HashiCorp Vault Transit as the KMS, end to end, against a Vault dev server in Docker on the
# host network. An object encrypted under OBJELITH_KMS_SECRET stays readable once Vault is set.
# New SSE-S3 and SSE-KMS objects get data keys Vault wraps; an unknown key id is refused.
# Keys are created, listed and rotated, and a rotation job moves the old object to Vault and
# re-wraps another with its key's new version, and one more with another Vault key. Restarted with only an AppRole login, the server
# reads everything. With Vault gone, encrypted reads and writes fail; plain ones go on.
#   scripts/kms-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9590}; EP=http://127.0.0.1:$PORT; VAULT=http://127.0.0.1:18200
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; docker rm -f objelith-test-vault > /dev/null 2>&1; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
docker run -d --rm --network host --cap-add IPC_LOCK --name objelith-test-vault -e VAULT_DEV_ROOT_TOKEN_ID=root -e VAULT_DEV_LISTEN_ADDRESS=127.0.0.1:18200 hashicorp/vault > /dev/null || fail "docker run"
v() { docker exec -i -e VAULT_ADDR=$VAULT -e VAULT_TOKEN=root objelith-test-vault vault "$@"; }
for _ in $(seq 60); do v status > /dev/null 2>&1 && break; sleep 0.5; done
v secrets enable transit > /dev/null && v auth enable approle > /dev/null || fail "Vault setup"
echo 'path "transit/*" { capabilities = ["create", "read", "update", "list"] }' | v policy write objelith - > /dev/null
v write auth/approle/role/objelith token_policies=objelith token_ttl=1h > /dev/null
ROLE_ID=$(v read -field=role_id auth/approle/role/objelith/role-id)
SECRET_ID=$(v write -f -field=secret_id auth/approle/role/objelith/secret-id)

export OBJELITH_ACCESS_KEY=kmskey OBJELITH_SECRET_KEY=kmssecret1 OBJELITH_LISTEN=127.0.0.1:$PORT
SECRET=$(head -c 32 /dev/urandom | base64)
start() {
  env "$@" "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
stop() { kill $SERVER; wait $SERVER 2>/dev/null; SERVER=; }
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
wrapped() { "$BIN" admin inspect sec "$1" | tr -d ' \n' | sed -n 's/.*"wrapped":\[\([0-9,]*\)\].*/\1/p' | tr ',' '\n' | head -n 40 | awk '{printf "%c", $1}'; }
finish() {
  for _ in $(seq 100); do grep -q '"state": "done"' <<< "$("$BIN" admin job "$1")" && return; sleep 0.1; done
  fail "job $1 did not finish: $("$BIN" admin job "$1")"
}
job() { "$BIN" admin "$@" | sed -n 's/.*"id": *"\([^"]*\)".*/\1/p'; }
sse=(-H "x-amz-server-side-encryption: AES256")
kms=(-H "x-amz-server-side-encryption: aws:kms")

start OBJELITH_KMS_SECRET="$SECRET"
s3 -X PUT "$EP/sec" > /dev/null || fail "create bucket"
echo old | s3 -T - "${sse[@]}" "$EP/sec/old" > /dev/null || fail "SSE-S3 put with the secret"
stop

start OBJELITH_KMS_SECRET="$SECRET" OBJELITH_KMS_VAULT_ENDPOINT=$VAULT OBJELITH_KMS_VAULT_TOKEN=root
grep -q '"test": "ok"' <<< "$("$BIN" admin encryption)" || fail "self-test: $("$BIN" admin encryption)"
"$BIN" admin kms-key-add app-key > /dev/null || fail "kms-key-add"
grep -q '{"name":"app-key","version":1},{"name":"objelith-sse-s3","version":1}' <<< "$("$BIN" admin kms-keys | tr -d ' \n')" || fail "kms-keys: $("$BIN" admin kms-keys)"
echo "ok: Vault passes the self-test; app-key is created, and listed with the SSE-S3 key"
echo new | s3 -T - "${sse[@]}" "$EP/sec/new" > /dev/null || fail "SSE-S3 put through Vault"
echo kms | s3 -T - "${kms[@]}" -H "x-amz-server-side-encryption-aws-kms-key-id: app-key" "$EP/sec/kms" > /dev/null || fail "SSE-KMS put through Vault"
[ "$(wrapped new | head -c 33)" = "transit:objelith-sse-s3:vault:v1:" ] || fail "new is wrapped as: $(wrapped new)"
[ "$(wrapped kms | head -c 25)" = "transit:app-key:vault:v1:" ] || fail "kms is wrapped as: $(wrapped kms)"
refused=$(echo x | s3 -T - "${kms[@]}" -H "x-amz-server-side-encryption-aws-kms-key-id: no-such-key" "$EP/sec/bad" 2>&1)
grep -q "KMS.NotFoundException" <<< "$refused" || fail "an unknown key id was not refused: $refused"
[ "$(s3 "$EP/sec/old")$(s3 "$EP/sec/new")$(s3 "$EP/sec/kms")" = oldnewkms ] || fail "reads"
echo "ok: SSE-S3 and SSE-KMS data keys are wrapped by Vault; an unknown key id is refused; the old object still reads"
finish "$(job rotate sec to=sse-s3 prefix=old)"
[ "$(wrapped old | head -c 33)" = "transit:objelith-sse-s3:vault:v1:" ] || fail "old is wrapped as: $(wrapped old | od -c | head -2)"
"$BIN" admin kms-key-rotate app-key > /dev/null || fail "kms-key-rotate"
finish "$(job rotate sec to=kms:app-key prefix=kms)"
[ "$(wrapped kms | head -c 25)" = "transit:app-key:vault:v2:" ] || fail "kms is wrapped as: $(wrapped kms)"
finish "$(job rotate sec to=kms:app-key prefix=new)"
[ "$(wrapped new | head -c 25)" = "transit:app-key:vault:v2:" ] || fail "new is wrapped as: $(wrapped new)"
[ "$(s3 "$EP/sec/new")" = new ] || fail "new does not read after moving to app-key"
echo "ok: a rotation job moves the old object to Vault, re-wraps another with app-key's version 2, and moves one from the SSE-S3 key to app-key"
stop

start OBJELITH_KMS_VAULT_ENDPOINT=$VAULT OBJELITH_KMS_VAULT_APPROLE_ID="$ROLE_ID" OBJELITH_KMS_VAULT_APPROLE_SECRET="$SECRET_ID"
[ "$(s3 "$EP/sec/old")$(s3 "$EP/sec/new")$(s3 "$EP/sec/kms")" = oldnewkms ] || fail "reads with AppRole only"
echo again | s3 -T - "${sse[@]}" "$EP/sec/again" > /dev/null || fail "SSE-S3 put with AppRole"
echo "ok: with an AppRole login and no server secret, every object reads and new ones encrypt"

docker rm -f objelith-test-vault > /dev/null
s3 "$EP/sec/kms" > /dev/null 2>&1 && fail "read an SSE-KMS object with Vault gone"
echo x | s3 -T - "${sse[@]}" "$EP/sec/down" > /dev/null 2>&1 && fail "wrote an SSE-S3 object with Vault gone"
echo plain | s3 -T - "$EP/sec/plain" > /dev/null || fail "a plain put with Vault gone"
echo "ok: with Vault gone, encrypted reads and writes fail and plain ones go on"
