#!/usr/bin/env bash
# Certificates from an ACME CA, end to end, against Let's Encrypt's test CA, pebble, in Docker on
# the host network. Pebble validates the TLS-ALPN-01 challenge on objelith's own port and rejects
# some nonces on purpose. The certificate is served to clients that trust pebble's root. A forced
# renewal serves a new one, and a restart serves the stored one without ordering, showing the
# renewal window pebble suggests through ACME Renewal Info. When pebble moves that window into the
# past, the next check orders a replacement and logs the CA's explanation. A domain that can't be
# validated is reported and leaves the old certificate in place. Setting certificate files as well
# is refused.
#   scripts/acme-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9594}; PEBBLE=ghcr.io/letsencrypt/pebble
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; docker rm -f objelith-test-pebble > /dev/null 2>&1; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }

id=$(docker create $PEBBLE) && docker cp -q "$id:/test/certs/pebble.minica.pem" "$WORK/minica.pem" && docker rm "$id" > /dev/null || fail "pebble's CA"
cat > "$WORK/pebble.json" <<EOF
{"pebble": {"listenAddress": "127.0.0.1:14000", "managementListenAddress": "127.0.0.1:15000",
  "certificate": "test/certs/localhost/cert.pem", "privateKey": "test/certs/localhost/key.pem",
  "httpPort": 5002, "tlsPort": $PORT, "keyAlgorithm": "ecdsa", "retryAfter": {"authz": 1, "order": 1}}}
EOF
docker run -d --rm --network host --name objelith-test-pebble -v "$WORK/pebble.json:/pebble.json:ro" -e PEBBLE_VA_NOSLEEP=1 $PEBBLE -config /pebble.json > /dev/null || fail "docker run"
for _ in $(seq 50); do curl -s --cacert "$WORK/minica.pem" -o /dev/null https://localhost:14000/dir && break; sleep 0.2; done

export OBJELITH_ACCESS_KEY=acmekey OBJELITH_SECRET_KEY=acmesecret1 OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_TLS_ACME_DIRECTORY=https://localhost:14000/dir OBJELITH_TLS_ACME_EMAIL=ops@example.org
start() {
  env OBJELITH_TLS_CA="$WORK/minica.pem" "$@" "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do (exec 3<> /dev/tcp/127.0.0.1/$PORT) 2> /dev/null && return; sleep 0.1; done
  fail "server did not start"
}
stop() { kill $SERVER; wait $SERVER 2>/dev/null; SERVER=; }
admin() { OBJELITH_TLS_CA="$WORK/root.pem" OBJELITH_TLS_ACME_DOMAINS=localhost "$BIN" admin "$@" | tr -d ' \n'; }
served() { openssl s_client -connect 127.0.0.1:$PORT -servername localhost < /dev/null 2> /dev/null | openssl x509 -noout -fingerprint -sha256; }

start OBJELITH_TLS_ACME_DOMAINS=localhost
for _ in $(seq 100); do served > /dev/null 2>&1 && break; sleep 0.2; done
curl -sk https://localhost:15000/roots/0 > "$WORK/root.pem" || fail "pebble's root"
code=$(curl -s -o /dev/null -w '%{http_code}' --cacert "$WORK/root.pem" https://localhost:$PORT/_health/live) || fail "curl does not trust the certificate"
[ "$code" = 200 ] || fail "the health check got $code"
status=$(admin tls)
grep -q '"source":"acme"' <<< "$status" && grep -q '"names":\["localhost"\]' <<< "$status" && grep -q '"issuer":"PebbleIntermediateCA' <<< "$status" && grep -q '"error":null' <<< "$status" || fail "tls: $status"
[ "$(stat -c %a "$WORK/data/acme/key.pem")$(stat -c %a "$WORK/data/acme/account.key")" = 600600 ] || fail "the keys are readable by others"
echo "ok: pebble validates the challenge on the server's port; the certificate is served and trusted"
first=$(served)
admin tls-renew > /dev/null || fail "tls-renew"
second=$(served)
[ -n "$second" ] && [ "$first" != "$second" ] || fail "the renewed certificate is not served"
curl -sf -o /dev/null --cacert "$WORK/root.pem" https://localhost:$PORT/_health/live || fail "curl after renewal"
echo "ok: a forced renewal serves a new certificate at once"
stop

start OBJELITH_TLS_ACME_DOMAINS=localhost
[ "$(served)" = "$second" ] || fail "the stored certificate is not served after a restart"
sleep 1
status=$(admin tls)
grep -q '"checked":null' <<< "$status" || fail "a restart ordered again: $status"
grep -q '"window":{"end":[0-9]*,"explanation":null,"start":[0-9]*}' <<< "$status" || fail "no renewal window from pebble: $status"
echo "ok: after a restart the stored certificate serves, none is ordered, and pebble's renewal window shows"
stop

python3 -I -c 'import json,sys; print(json.dumps({"Certificate": open(sys.argv[1]).read(), "ARIResponse": json.dumps({"suggestedWindow": {"start": "2020-01-01T00:00:00Z", "end": "2020-01-02T00:00:00Z"}, "explanationURL": "https://example.org/incident"})}))' "$WORK/data/acme/cert.pem" > "$WORK/ari.json" 2>/dev/null || fail "ari.json"
curl -sfk -o /dev/null -d @"$WORK/ari.json" https://localhost:15000/set-renewal-info/ || fail "set-renewal-info"
start OBJELITH_TLS_ACME_DOMAINS=localhost
for _ in $(seq 100); do [ "$(served)" != "$second" ] && break; sleep 0.2; done
third=$(served)
[ -n "$third" ] && [ "$third" != "$second" ] || fail "a past renewal window did not renew"
grep -q "as the CA suggests: https://example.org/incident" "$WORK/server.log" || fail "the CA's explanation is not logged"
grep -q "is a replacement of" <<< "$(docker logs objelith-test-pebble 2>&1)" || fail "the order does not name the certificate it replaces"
echo "ok: a renewal window in the past orders a replacement at once, naming the old certificate and logging why"
stop

start OBJELITH_TLS_ACME_DOMAINS=localhost,nowhere.invalid
for _ in $(seq 100); do grep -q '"error":"' <<< "$(admin tls)" && break; sleep 0.2; done
status=$(admin tls)
grep -q '"error":"nowhere.invalid' <<< "$status" || fail "no error for a domain that can't be validated: $status"
[ "$(served)" = "$third" ] || fail "the old certificate is not served after a failed order"
echo "ok: a domain that can't be validated is reported, and the old certificate stays"
stop

env OBJELITH_TLS_ACME_DOMAINS=localhost OBJELITH_TLS_CERT=/dev/null OBJELITH_TLS_KEY=/dev/null "$BIN" "$WORK/data" > "$WORK/both.log" 2>&1 && fail "started with both"
grep -q "not both" "$WORK/both.log" || fail "both: $(cat "$WORK/both.log")"
echo "ok: setting certificate files as well is refused"
