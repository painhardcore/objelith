#!/usr/bin/env bash
# Single sign-on against a stand-in identity provider (stdlib Python, RS256 through openssl):
# STS AssumeRoleWithWebIdentity hands out temporary keys that get exactly their token's
# policies, through curl and through boto3 (presigned URLs too); tokens for another audience,
# expired, or signed by another key get none; a forged session token is refused; the console's
# code flow with PKCE ends in working keys; and a new root secret revokes every session.
#   scripts/oidc-test.sh   (boto3 from PYTHON, default the s3-tests venv)
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PYTHON=${PYTHON:-/var/tmp/compat/venv/bin/python}
PORT=${PORT:-9720}; EP=http://127.0.0.1:$PORT; CONSOLE=http://127.0.0.1:$((PORT + 1))
IDP_PORT=$((PORT + 2)); IDP=http://127.0.0.1:$IDP_PORT
WORK=$(mktemp -d); SERVER=; IDPPID=
trap 'kill -9 $SERVER $IDPPID 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_CONSOLE_LISTEN=127.0.0.1:$((PORT + 1))
export OBJELITH_OIDC_ISSUER=$IDP OBJELITH_OIDC_CLIENT_ID=objelith OBJELITH_OIDC_CLAIM=groups OBJELITH_OIDC_POLICY=readonly
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; tail -3 "$WORK/idp.log"; exit 1; }
expect() { [ "$1" = "$2" ] || fail "$3: got $2, want $1"; }
code() { curl -sS -o /dev/null -w '%{http_code}' "$@"; }
root() { code --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$@"; }

mkdir -p "$WORK/idp"
openssl genrsa -out "$WORK/idp/key.pem" 2048 2> /dev/null
openssl genrsa -out "$WORK/idp/other.pem" 2048 2> /dev/null
cat > "$WORK/idp/idp.py" <<'EOF'
import base64, hashlib, json, subprocess, sys, time, urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
port, key, other = int(sys.argv[1]), sys.argv[2], sys.argv[3]
iss = f"http://127.0.0.1:{port}"
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
n = subprocess.run(["openssl", "rsa", "-in", key, "-noout", "-modulus"], capture_output=True, text=True).stdout.strip().split("=")[1]
JWKS = {"keys": [{"kty": "RSA", "kid": "k1", "alg": "RS256", "use": "sig", "n": b64(bytes.fromhex(n)), "e": "AQAB"}]}
def jwt(claims, signer=key):
    msg = b64(json.dumps({"alg": "RS256", "kid": "k1", "typ": "JWT"}).encode()) + "." + b64(json.dumps(claims).encode())
    sig = subprocess.run(["openssl", "dgst", "-sha256", "-sign", signer], input=msg.encode(), capture_output=True).stdout
    return msg + "." + b64(sig)
codes = {}
class H(BaseHTTPRequestHandler):
    def send(self, status, body=b"", ctype="application/json", location=None):
        self.send_response(status)
        if location: self.send_header("Location", location)
        self.send_header("Content-Type", ctype); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        u = urllib.parse.urlsplit(self.path); q = dict(urllib.parse.parse_qsl(u.query))
        if u.path == "/.well-known/openid-configuration":
            self.send(200, json.dumps({"issuer": iss, "authorization_endpoint": iss + "/authorize", "token_endpoint": iss + "/token", "jwks_uri": iss + "/jwks"}).encode())
        elif u.path == "/jwks":
            self.send(200, json.dumps(JWKS).encode())
        elif u.path == "/mint":  # test helper: a token with these claims
            c = {"iss": iss, "aud": q.get("aud", "objelith"), "sub": q.get("sub", "alice"), "exp": int(time.time()) + int(q.get("ttl", "600"))}
            if "groups" in q: c["groups"] = q["groups"].split(",")
            self.send(200, jwt(c, other if q.get("other") else key).encode(), "text/plain")
        elif u.path == "/authorize":  # approves at once, as carol in group readwrite
            assert q["response_type"] == "code" and q["client_id"] == "objelith" and q["code_challenge_method"] == "S256"
            codes["c1"] = q
            self.send(302, location=q["redirect_uri"] + "?" + urllib.parse.urlencode({"code": "c1", "state": q["state"]}))
        else:
            self.send(404)
    def do_POST(self):
        f = dict(urllib.parse.parse_qsl(self.rfile.read(int(self.headers["Content-Length"])).decode()))
        a = codes.pop(f.get("code"), None)
        if not a or b64(hashlib.sha256(f["code_verifier"].encode()).digest()) != a["code_challenge"] or f["redirect_uri"] != a["redirect_uri"]:
            return self.send(400, b'{"error": "invalid_grant"}')
        c = {"iss": iss, "aud": "objelith", "sub": "carol", "nonce": a["nonce"], "exp": int(time.time()) + 600, "groups": ["readwrite"]}
        self.send(200, json.dumps({"id_token": jwt(c), "token_type": "Bearer"}).encode())
    def log_message(self, *a): pass
HTTPServer(("127.0.0.1", port), H).serve_forever()
EOF
python3 -I "$WORK/idp/idp.py" "$IDP_PORT" "$WORK/idp/key.pem" "$WORK/idp/other.pem" > "$WORK/idp.log" 2>&1 & IDPPID=$!

start() {
  "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 300); do curl -s -o /dev/null "$EP" && curl -s -o /dev/null "$IDP/jwks" && return; sleep 0.1; done
  fail "server or identity provider did not start"
}
start
echo hello > "$WORK/body"
expect 200 "$(root -X PUT "$EP/docs")" "create docs"
expect 200 "$(root -T "$WORK/body" "$EP/docs/a")" "root PUT"

mint() { curl -sS "$IDP/mint?$1"; }
sts() { curl -sS -X POST "$EP/" -d Action=AssumeRoleWithWebIdentity -d Version=2011-06-15 --data-urlencode "WebIdentityToken=$1" "${@:2}"; }
field() { sed -n "s:.*<$1>\([^<]*\)</$1>.*:\1:p"; }
as_session() { local ak=$1 sk=$2 tok=$3; shift 3; code --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ak:$sk" -H "x-amz-security-token: $tok" "$@"; }

allowed() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$1:$2" -H "x-amz-security-token: $3" -d '{"bucket":"docs"}' "$EP/_admin/v1/me/allowed"; }

# Group readwrite names a policy: full access.
R=$(sts "$(mint 'sub=alice&groups=staff,readwrite')")
AK=$(echo "$R" | field AccessKeyId); SK=$(echo "$R" | field SecretAccessKey); TOK=$(echo "$R" | field SessionToken)
[ -n "$AK" ] && [ -n "$TOK" ] || fail "STS answered: $R"
echo "$R" | grep -q '<SubjectFromWebIdentityToken>alice</SubjectFromWebIdentityToken>' || fail "no subject in $R"
expect 200 "$(as_session "$AK" "$SK" "$TOK" "$EP/docs/a")" "readwrite session GET"
expect 200 "$(as_session "$AK" "$SK" "$TOK" -T "$WORK/body" "$EP/docs/b")" "readwrite session PUT"
A=$(allowed "$AK" "$SK" "$TOK"); grep -q '"s3:PutObject":true' <<< "$A" || fail "a readwrite session is told it may not write: $A"
expect 403 "$(code --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AK:$SK" "$EP/docs/a")" "temporary keys without their token"
FORGED="$(echo "$TOK" | cut -d. -f1)x.$(echo "$TOK" | cut -d. -f2)"
expect 400 "$(as_session "$AK" "$SK" "$FORGED" "$EP/docs/a")" "forged session token"
expect 403 "$(as_session "$AK" "wrongsecretwrongsecret" "$TOK" "$EP/docs/a")" "wrong secret with a real token"
expect 403 "$(as_session "$AK" "$SK" "$TOK" "$EP/_admin/v1/users")" "a session is not root"

# No group names a policy: OBJELITH_OIDC_POLICY's readonly.
R=$(sts "$(mint 'sub=bob&groups=staff')")
AK=$(echo "$R" | field AccessKeyId); SK=$(echo "$R" | field SecretAccessKey); TOK=$(echo "$R" | field SessionToken)
expect 200 "$(as_session "$AK" "$SK" "$TOK" "$EP/docs/a")" "readonly session GET"
expect 403 "$(as_session "$AK" "$SK" "$TOK" -T "$WORK/body" "$EP/docs/c")" "readonly session PUT"
A=$(allowed "$AK" "$SK" "$TOK"); grep -q '"s3:PutObject":false' <<< "$A" && ! grep -q true <<< "$A" || fail "a readonly session is told it may write: $A"

# Tokens that must get nothing.
expect 400 "$(code -X POST "$EP/" -d Action=AssumeRoleWithWebIdentity --data-urlencode "WebIdentityToken=$(mint 'aud=someone-else')")" "another audience"
expect 400 "$(code -X POST "$EP/" -d Action=AssumeRoleWithWebIdentity --data-urlencode "WebIdentityToken=$(mint 'ttl=-120')")" "expired token"
expect 400 "$(code -X POST "$EP/" -d Action=AssumeRoleWithWebIdentity --data-urlencode "WebIdentityToken=$(mint 'other=1')")" "token signed by another key"
expect 400 "$(code -X POST "$EP/" -d Action=AssumeRoleWithWebIdentity -d DurationSeconds=60 --data-urlencode "WebIdentityToken=$(mint '')")" "too short a duration"
expect 400 "$(code -X POST "$EP/" -d Action=AssumeRole)" "other STS actions"

# An AWS SDK: STS through its own credential flow, then S3 and a presigned URL.
if [ -x "$PYTHON" ]; then
  mint 'sub=dora&groups=readwrite' > "$WORK/web-token"
  URL=$(EP=$EP TOKEN_FILE=$WORK/web-token "$PYTHON" -I - <<'EOF'
import os, boto3
sts = boto3.client("sts", endpoint_url=os.environ["EP"], region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
c = sts.assume_role_with_web_identity(RoleArn="arn:aws:iam::000000000000:role/any", RoleSessionName="test", WebIdentityToken=open(os.environ["TOKEN_FILE"]).read())["Credentials"]
s3 = boto3.client("s3", endpoint_url=os.environ["EP"], region_name="us-east-1", aws_access_key_id=c["AccessKeyId"], aws_secret_access_key=c["SecretAccessKey"], aws_session_token=c["SessionToken"])
s3.put_object(Bucket="docs", Key="from-sdk", Body=b"sdk")
assert s3.get_object(Bucket="docs", Key="from-sdk")["Body"].read() == b"sdk"
assert "from-sdk" in [o["Key"] for o in s3.list_objects_v2(Bucket="docs")["Contents"]]
print(s3.generate_presigned_url("get_object", Params={"Bucket": "docs", "Key": "a"}, ExpiresIn=300))
EOF
  ) || fail "boto3 with web identity credentials"
  expect 200 "$(code "$URL")" "presigned URL with a session token"
  expect 400 "$(code "${URL/x-amz-security-token=/x-amz-security-token=x}")" "presigned URL with a changed token"
else
  echo "skipping the boto3 checks: no $PYTHON"
fi

# The console: SSO is offered, and the code flow ends in keys in the fragment.
grep -q '"enabled":true' <<< "$(curl -sS "$CONSOLE/_console/oidc.json")" || fail "console does not offer SSO"
LOC=$(curl -sS -o /dev/null -w '%{redirect_url}' -c "$WORK/jar" "$CONSOLE/_console/oidc/login")
case $LOC in "$IDP/authorize?"*) ;; *) fail "login redirects to $LOC" ;; esac
BACK=$(curl -sS -o /dev/null -w '%{redirect_url}' "$LOC")
case $BACK in "$CONSOLE/_console/oidc/callback?"*) ;; *) fail "the provider sends back to $BACK" ;; esac
expect "$CONSOLE/_console/#sso-error=" "$(curl -sS -o /dev/null -w '%{redirect_url}' "$BACK" | cut -d= -f1)=" "callback without the sign-in's cookie"
DONE=$(curl -sS -o /dev/null -w '%{redirect_url}' -b "$WORK/jar" "$BACK")
case $DONE in "$CONSOLE/_console/#sso="*) ;; *) fail "callback ends at $DONE" ;; esac
KEYS=$(echo "${DONE#*#sso=}" | tr '_-' '/+' | base64 -d 2> /dev/null)
AK=$(echo "$KEYS" | sed -n 's/.*"accessKey":"\([^"]*\)".*/\1/p'); SK=$(echo "$KEYS" | sed -n 's/.*"secretKey":"\([^"]*\)".*/\1/p'); TOK=$(echo "$KEYS" | sed -n 's/.*"sessionToken":"\([^"]*\)".*/\1/p')
echo "$KEYS" | grep -q '"user":"carol"' || fail "console keys: $KEYS"
expect 200 "$(as_session "$AK" "$SK" "$TOK" -T "$WORK/body" "$CONSOLE/docs/console")" "console session PUT"
expect "$CONSOLE/_console/#sso-error=" "$(curl -sS -o /dev/null -w '%{redirect_url}' -b "$WORK/jar" "$BACK" | cut -d= -f1)=" "a code used twice"

# A new root secret revokes every session.
kill -9 $SERVER; wait $SERVER 2> /dev/null
OBJELITH_SECRET_KEY=anothersecret123 start
expect 400 "$(as_session "$AK" "$SK" "$TOK" "$CONSOLE/docs/a")" "session after the root secret changed"
echo "oidc-test: ok"
