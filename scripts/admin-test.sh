#!/usr/bin/env bash
# The admin API through `objelith admin`: users with IAM policies get exactly what the policies
# allow, users without keep their own buckets, built-in and attached policies can't be deleted,
# quotas refuse writes past them, not overwrites that fit, and usage follows writes and deletes.
# Everything survives a restart; a deleted user's keys stop working. The console has a port of
# its own, where objects are sandboxed, and its address leads to the page.
#   scripts/admin-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9700}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ENDPOINT=$EP
CONSOLE=http://127.0.0.1:$((PORT + 1)); export OBJELITH_CONSOLE_LISTEN=127.0.0.1:$((PORT + 1))
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
as() { local ak=$1 sk=$2; shift 2; curl -sS -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ak:$sk" "$@"; }
root() { as rootkey rootsecret123 "$@"; }
alice() { as alicekey alicesecret1 "$@"; }
bob() { as bobkey bobsecret12 "$@"; }
admin() { "$BIN" admin "$@" 2> "$WORK/admin.err"; }
expect() { # want got what
  [ "$1" = "$2" ] || fail "$3: got $2, want $1"
}
printf '[{"id": "carol", "access_key": "carolkey", "secret_key": "carolsecret1"}]' > "$WORK/users.json"
start() {
  OBJELITH_USERS_FILE="$WORK/users.json" "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
start
head -c 600000 /dev/urandom > "$WORK/body"
expect 200 "$(root -X PUT "$EP/logs")" "create logs"
expect 200 "$(root -X PUT "$EP/data")" "create data"
expect 200 "$(root -T "$WORK/body" "$EP/logs/a")" "root PUT"

cat > "$WORK/logs-read.json" <<'EOF'
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket"], "Resource": ["arn:aws:s3:::logs", "arn:aws:s3:::logs/*"]}]}
EOF
admin policy-add logs-read "$WORK/logs-read.json" > /dev/null || fail "policy-add: $(cat "$WORK/admin.err")"
admin user-add alice alicekey alicesecret1 logs-read > /dev/null || fail "user-add: $(cat "$WORK/admin.err")"
admin user-add alice2 alicekey alicesecret1 > /dev/null && fail "accepted a repeated access key"
admin user-add dave davekey davesecret1 nosuch > /dev/null && fail "accepted an unknown policy"
admin users | grep -q '"id": "alice"' || fail "users does not list alice"
admin users | grep -q secret && fail "users shows secrets"
expect 200 "$(alice "$EP/logs/a")" "alice GET in logs"
expect 403 "$(alice -T "$WORK/body" "$EP/logs/b")" "alice PUT in logs"
expect 403 "$(alice "$EP/data?list-type=2")" "alice lists data"
expect 403 "$(alice -X PUT "$EP/alices")" "alice creates a bucket"
curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user alicekey:alicesecret1 "$EP/" | grep -q "<Name>logs</Name>" || fail "alice's bucket list lacks logs"
curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user alicekey:alicesecret1 "$EP/" | grep -q "<Name>data</Name>" && fail "alice's bucket list shows data"
expect 403 "$(alice "$EP/_admin/v1/users")" "alice uses the admin API"
echo "ok: a user with an IAM policy gets what it allows and nothing else"

admin user-policies alice readwrite > /dev/null || fail "user-policies: $(cat "$WORK/admin.err")"
expect 200 "$(alice -T "$WORK/body" "$EP/data/x")" "alice PUT with readwrite"
admin user-add bob bobkey bobsecret12 > /dev/null || fail "user-add bob"
expect 200 "$(bob -X PUT "$EP/bobs")" "bob creates his bucket"
expect 200 "$(bob -T "$WORK/body" "$EP/bobs/x")" "bob PUT in his bucket"
expect 403 "$(bob "$EP/logs/a")" "bob GET in logs"
echo "ok: policies change at once; a user without policies has its own buckets"

# Side effects a request asks for in headers need their own permission, as on AWS.
cat > "$WORK/locked-rw.json" <<'EOF'
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:ListBucket"], "Resource": ["arn:aws:s3:::locked", "arn:aws:s3:::locked/*"]}]}
EOF
admin policy-add locked-rw "$WORK/locked-rw.json" > /dev/null || fail "policy-add locked-rw: $(cat "$WORK/admin.err")"
admin user-add eve evekey evesecret12 locked-rw > /dev/null || fail "user-add eve"
eve() { as evekey evesecret12 "$@"; }
expect 200 "$(root -X PUT -H "x-amz-bucket-object-lock-enabled: true" "$EP/locked")" "create locked"
until=$(date -u -d '+1 day' +%Y-%m-%dT%H:%M:%SZ)
V=$(curl -sS -D - -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -T "$WORK/body" \
  -H "x-amz-object-lock-mode: GOVERNANCE" -H "x-amz-object-lock-retain-until-date: $until" "$EP/locked/held" | tr -d '\r' | sed -n 's/^x-amz-version-id: //Ip')
[ -n "$V" ] || fail "no version id for locked/held"
expect 200 "$(eve -T "$WORK/body" "$EP/locked/plain")" "eve PUT"
expect 403 "$(eve -T "$WORK/body" -H "x-amz-tagging: a=b" "$EP/locked/tagged")" "eve PUT with tags, without s3:PutObjectTagging"
expect 403 "$(eve -T "$WORK/body" -H "x-amz-acl: public-read" "$EP/locked/public")" "eve PUT with an ACL, without s3:PutObjectAcl"
expect 403 "$(eve -T "$WORK/body" -H "x-amz-object-lock-legal-hold: ON" "$EP/locked/hold")" "eve PUT with a legal hold"
expect 403 "$(eve -X DELETE -H "x-amz-bypass-governance-retention: true" "$EP/locked/held?versionId=$V")" "eve bypasses governance"
printf '<Delete><Object><Key>held</Key><VersionId>%s</VersionId></Object></Delete>' "$V" > "$WORK/del.xml"
curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user evekey:evesecret12 -X POST -H "x-amz-bypass-governance-retention: true" \
  --data-binary @"$WORK/del.xml" "$EP/locked?delete" | grep -q "<Code>AccessDenied</Code>" || fail "eve bypasses governance through DeleteObjects"
expect 200 "$(root "$EP/locked/held?versionId=$V")" "held version after eve's tries"
expect 400 "$(eve -X PUT -T "$WORK/body" "$EP/locked/plain?uploadId=x&partNumber=1&tagging")" "two subresources"
expect 204 "$(root -X DELETE -H "x-amz-bypass-governance-retention: true" "$EP/locked/held?versionId=$V")" "root bypasses governance"
echo "ok: ACLs, tags, object lock and governance bypass need their own permissions; two subresources are refused"

# A copy is authorized against the source version it reads, not the latest one.
expect 200 "$(root -X PUT "$EP/vers")" "create vers"
expect 200 "$(root -X PUT --data '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>' "$EP/vers?versioning")" "enable versioning"
OLD=$(curl -sS -D - -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -T "$WORK/body" "$EP/vers/doc" | tr -d '\r' | sed -n 's/^x-amz-version-id: //Ip')
expect 200 "$(root -T "$WORK/body" -H "x-amz-acl: public-read" "$EP/vers/doc")" "PUT a public latest version"
expect 200 "$(bob -X PUT -H "x-amz-copy-source: /vers/doc" "$EP/bobs/latest")" "bob copies the public latest version"
expect 403 "$(bob -X PUT -H "x-amz-copy-source: /vers/doc?versionId=$OLD" "$EP/bobs/old")" "bob copies the private older version"
echo "ok: a copy needs read access to the source version it copies"

expect 200 "$(curl -s -o /dev/null -w '%{http_code}' "$EP/vers/doc")" "anonymous GET of a public object"
expect 400 "$(curl -s -o /dev/null -w '%{http_code}' "$EP/vers/doc?response-content-type=text/html")" "anonymous response override"
H=$(curl -sS -D - -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$EP/vers/doc?response-set-cookie=a%3Db&response-content-type=text/plain" | tr -d '\r')
grep -qi "^set-cookie" <<< "$H" && fail "response-set-cookie set a header"
grep -qix "content-type: text/plain" <<< "$H" || fail "response-content-type did not apply"
echo "ok: only signed requests override response headers, and only the six S3 allows"

cat > "$WORK/protect.json" <<'EOF'
{"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Action": "s3:DeleteObject", "Resource": "arn:aws:s3:::guarded/*", "Condition": {"StringEquals": {"s3:ExistingObjectTag/protected": "true"}}}]}
EOF
admin policy-add protect "$WORK/protect.json" > /dev/null || fail "policy-add protect: $(cat "$WORK/admin.err")"
admin user-policies alice readwrite protect > /dev/null || fail "user-policies alice: $(cat "$WORK/admin.err")"
expect 200 "$(root -X PUT "$EP/guarded")" "create guarded"
expect 200 "$(root -T "$WORK/body" -H "x-amz-tagging: protected=true" "$EP/guarded/keep")" "PUT a protected object"
expect 403 "$(alice -X DELETE "$EP/guarded/keep")" "alice deletes a protected object"
printf '<Delete><Object><Key>keep</Key></Object></Delete>' > "$WORK/del-keep.xml"
md5=$(openssl md5 -binary "$WORK/del-keep.xml" | base64)
curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user alicekey:alicesecret1 -X POST -H "content-md5: $md5" \
  --data-binary @"$WORK/del-keep.xml" "$EP/guarded?delete" | grep -q "<Code>AccessDenied</Code>" || fail "alice deletes a protected object through DeleteObjects"
expect 200 "$(root "$EP/guarded/keep")" "the protected object after alice's tries"
expect 400 "$(alice -X POST -H "content-md5: AAAAAAAAAAAAAAAAAAAAAA==" --data-binary @"$WORK/del-keep.xml" "$EP/guarded?delete")" "DeleteObjects with a wrong Content-MD5"
admin user-policies alice readwrite > /dev/null || fail "user-policies alice back"
echo "ok: DeleteObjects honors tag conditions per key and checks Content-MD5"

admin policy-rm readwrite > /dev/null && fail "deleted a built-in policy"
admin user-policies bob logs-read > /dev/null || fail "attach logs-read to bob"
admin policy-rm logs-read > /dev/null && fail "deleted an attached policy"
grep -q DeleteConflict "$WORK/admin.err" || fail "no DeleteConflict: $(cat "$WORK/admin.err")"
admin user-rm carol > /dev/null && fail "deleted a user from the users file"
grep -q Conflict "$WORK/admin.err" || fail "carol's deletion was refused for the wrong reason: $(cat "$WORK/admin.err")"
echo "ok: built-in, attached and startup entries are protected"

printf '<script>alert(1)</script>' > "$WORK/page.html"
expect 200 "$(root -T "$WORK/page.html" -H "content-type: text/html" "$EP/logs/page.html")" "PUT an HTML object"
expect 200 "$(curl -s -o /dev/null -w '%{http_code}' "$CONSOLE/_console/")" "console page on the console port"
[ "$(curl -s -o /dev/null -w '%{redirect_url}' "$CONSOLE/")" = "$CONSOLE/_console/" ] || fail "the console's address does not lead to the page"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$EP/_console/")" = 200 ] && fail "the S3 port serves the console"
headers() { curl -sS -D - -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$1" | tr -d '\r'; }
headers "$CONSOLE/logs/page.html" | grep -qix "content-security-policy: sandbox" || fail "an object on the console port is not sandboxed"
headers "$EP/logs/page.html" | grep -qi "content-security-policy" && fail "an object on the S3 port is sandboxed"
echo "ok: the console has a port of its own, where objects are sandboxed"

admin quota data 1000000 > /dev/null || fail "quota: $(cat "$WORK/admin.err")"
# Clients send Expect: 100-continue, as AWS SDKs do, to learn of the refusal before sending the body.
expect 400 "$(root -H "Expect: 100-continue" -T "$WORK/body" "$EP/data/y")" "PUT past the quota"
admin usage | tr -d ' \n' | grep -q '"bucket":"data","bytes":600000,"objects":1,"quota":1000000' || fail "usage: $(admin usage)"
expect 204 "$(root -X DELETE "$EP/data/x")" "DELETE"
expect 200 "$(root -T "$WORK/body" "$EP/data/y")" "PUT after freeing space"
admin quota data 600000 > /dev/null
printf x > "$WORK/one"
expect 200 "$(root -T "$WORK/one" "$EP/data/y")" "an overwrite that frees space in a full bucket"
expect 200 "$(root -T "$WORK/body" "$EP/data/y")" "an overwrite that fills the bucket"
admin quota data none > /dev/null
expect 200 "$(root -T "$WORK/body" "$EP/data/z")" "PUT with the quota removed"
echo "ok: quotas refuse writes past them; usage follows writes and deletes"

kill -9 $SERVER; wait $SERVER 2>/dev/null; start
expect 200 "$(alice -T "$WORK/body" "$EP/data/w")" "alice after a restart"
expect 403 "$(bob -T "$WORK/body" "$EP/bobs/y")" "bob, now governed by logs-read, after a restart"
admin usage | tr -d ' \n' | grep -q '"bucket":"data","bytes":1800000,"objects":3' || fail "usage after restart: $(admin usage)"
admin user-rm alice > /dev/null || fail "user-rm"
expect 403 "$(alice "$EP/data/w")" "deleted alice"
echo "ok: users, policies and usage survive a restart; deleted users' keys stop working"
