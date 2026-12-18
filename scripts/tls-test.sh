#!/usr/bin/env bash
# TLS end to end: HTTPS serving with a self-signed certificate, a webhook over https, an import
# from an https source, and a certificate swapped on disk being picked up without a restart.
#   scripts/tls-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9600}; PLAIN=$((PORT + 1)); HOOK_PORT=$((PORT + 2)); EP=https://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=; TARGET=; HOOK=
trap 'kill -9 $SERVER $TARGET $HOOK 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=tlskey OBJELITH_SECRET_KEY=tlssecret123
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
s3() { curl -sS --fail-with-body --cacert "$WORK/ca.pem" --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj "/CN=test CA" -keyout "$WORK/ca.key" -out "$WORK/ca.pem" 2>/dev/null || fail "openssl CA"
cert() { # name: a server certificate for 127.0.0.1 signed by the test CA
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$1" -keyout "$WORK/$1.key" -out "$WORK/$1.csr" 2>/dev/null &&
    openssl x509 -req -in "$WORK/$1.csr" -CA "$WORK/ca.pem" -CAkey "$WORK/ca.key" -days 2 -out "$WORK/$1.pem" \
      -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n') 2>/dev/null || fail "openssl $1"
}
served() { openssl s_client -connect "127.0.0.1:$PORT" < /dev/null 2>/dev/null | openssl x509 -noout -subject 2>/dev/null; }
cert one; cert two
cp "$WORK/one.pem" "$WORK/cert.pem"; cp "$WORK/one.key" "$WORK/key.pem"

# The webhook serves https with certificate "one"; objelith trusts the test CA through OBJELITH_TLS_CA.
cat > "$WORK/hook.py" <<'EOF'
import http.server, json, ssl, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        r = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["Records"][0]
        with open(sys.argv[2], "a") as f: f.write(f'{r["eventName"]} {r["s3"]["object"]["key"]}\n')
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(sys.argv[3], sys.argv[4])
srv.socket = ctx.wrap_socket(srv.socket, server_side=True); srv.serve_forever()
EOF
python3 -I "$WORK/hook.py" "$HOOK_PORT" "$WORK/got" "$WORK/one.pem" "$WORK/one.key" & HOOK=$!
touch "$WORK/got"

OBJELITH_TLS_CERT="$WORK/cert.pem" OBJELITH_TLS_KEY="$WORK/key.pem" OBJELITH_TLS_CA="$WORK/ca.pem" OBJELITH_LISTEN=127.0.0.1:$PORT \
  OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_T1=https://127.0.0.1:$HOOK_PORT/hook "$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null --cacert "$WORK/ca.pem" "$EP" && break; sleep 0.1; done
curl -s -o /dev/null "http://127.0.0.1:$PORT" && fail "plain HTTP was served on the TLS port"
head -c 3000000 /dev/urandom > "$WORK/body"
s3 -X PUT "$EP/bkt" > /dev/null || fail "create bucket"
s3 -X PUT "$EP/bkt?notification" -d "<NotificationConfiguration><QueueConfiguration><Id>all</Id><Queue>arn:objelith:sqs::T1:webhook</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>" > /dev/null || fail "PUT notification"
s3 -T "$WORK/body" "$EP/bkt/obj" > /dev/null || fail "PUT over https"
[ "$(s3 "$EP/bkt/obj" | md5sum)" = "$(md5sum < "$WORK/body")" ] || fail "GET over https reads wrong"
echo "ok: https PUT and GET"
for _ in $(seq 50); do grep -q "ObjectCreated:Put obj" "$WORK/got" && break; sleep 0.1; done
grep -q "ObjectCreated:Put obj" "$WORK/got" || fail "the https webhook got no record"
echo "ok: webhook over https"

OBJELITH_LISTEN=127.0.0.1:$PLAIN "$BIN" "$WORK/target" > "$WORK/target.log" 2>&1 & TARGET=$!
for _ in $(seq 50); do curl -s -o /dev/null "http://127.0.0.1:$PLAIN" && break; sleep 0.1; done
SSL_CERT_FILE="$WORK/ca.pem" OBJELITH_SOURCE_ACCESS_KEY=tlskey OBJELITH_SOURCE_SECRET_KEY=tlssecret123 \
  "$BIN" import "$EP" "http://127.0.0.1:$PLAIN" > "$WORK/import.log" 2>&1 || { cat "$WORK/import.log"; fail "import from https"; }
[ "$(s3 "http://127.0.0.1:$PLAIN/bkt/obj" | md5sum)" = "$(md5sum < "$WORK/body")" ] || fail "imported object reads wrong"
echo "ok: import from an https source"

grep -q "CN *= *one" <<< "$(served)" || fail "not serving certificate one"
cp "$WORK/two.key" "$WORK/key.pem"; cp "$WORK/two.pem" "$WORK/cert.pem"
for _ in $(seq 150); do grep -q "CN *= *two" <<< "$(served)" && break; sleep 0.1; done
grep -q "CN *= *two" <<< "$(served)" || fail "the new certificate was not picked up"
s3 "$EP/bkt/obj" > /dev/null || fail "GET after the certificate change"
echo "ok: new certificate picked up without a restart"

cp "$WORK/one.pem" "$WORK/cert.pem" # key.pem is still two's
sleep 11
for _ in $(seq 50); do served > /dev/null; grep -q "keeping the old TLS certificate" "$WORK/server.log" && break; sleep 0.1; done
grep -q "keeping the old TLS certificate.*the key is not the certificate's" "$WORK/server.log" || fail "a certificate without its key was not refused"
grep -q "CN *= *two" <<< "$(served)" || fail "a certificate without its key was loaded"
echo "ok: a certificate with another's key is refused, and the old pair kept"
