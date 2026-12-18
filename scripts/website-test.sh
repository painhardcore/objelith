#!/usr/bin/env bash
# Static website hosting, end to end: a bucket with a website configuration and a public-read
# policy is served on <bucket>.$OBJELITH_WEBSITE_DOMAIN with index documents, folder redirects
# and its error document; a redirecting bucket sends browsers elsewhere; the configuration
# survives a restart and goes away with DELETE ?website.
#   scripts/website-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9600}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=sitekey OBJELITH_SECRET_KEY=sitesecret OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_WEBSITE_DOMAIN=sites.test
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
# site <bucket> <path> [curl args...]: prints status, Location and body.
site() { local b=$1 p=$2; shift 2; curl -sS -H "Host: $b.sites.test:$PORT" -o "$WORK/body" -w '%{http_code} %{redirect_url}' "$@" "$EP$p"; echo " $(cat "$WORK/body")"; }
expect() { local got; got=$(site "${@:2}"); [[ "$got" == $1 ]] || fail "$2 $3: got [$got], want [$1]"; }
start() { "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!; for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done; }

start
s3 -X PUT "$EP/docs" > /dev/null || fail "create bucket"
for f in index.html about/index.html 404.html; do echo "page $f" | s3 -T - -H "Content-Type: text/html" "$EP/docs/$f" > /dev/null || fail "PUT $f"; done
expect "404 *NoSuchWebsiteConfiguration*" docs /
s3 -X PUT "$EP/docs?website" -d '<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>404.html</Key></ErrorDocument></WebsiteConfiguration>' > /dev/null || fail "PUT website"
grep -q "<Suffix>index.html</Suffix>" <<< "$(s3 "$EP/docs?website")" || fail "GET website"

# Private objects: the anonymous read is refused, and the error document is private too.
expect "403 *<h1>403 Forbidden</h1>*AccessDenied*" docs /
echo "ok: a private bucket's site answers 403 as an HTML page"

s3 -X PUT "$EP/docs?policy" -d '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::docs/*"}]}' > /dev/null || fail "PUT policy"
expect "200  page index.html" docs /
expect "200  page about/index.html" docs /about/
expect "302 $EP/about/ " docs /about # curl resolves the relative Location
expect "404  page 404.html" docs /nothing/here
expect "206  pag" docs / -r 0-2
expect "405 *MethodNotAllowed*" docs /index.html -X DELETE
[ "$(curl -s -o /dev/null -w '%{http_code}' -H "Host: docs.sites.test" -I "$EP/")" = 200 ] || fail "HEAD /"
echo "ok: index documents, folder redirect, error document, ranges and HEAD; writes refused"

# The S3 API on the plain host is unchanged: anonymous listing is still refused.
[ "$(curl -s -o /dev/null -w '%{http_code}' "$EP/docs")" = 403 ] || fail "anonymous ListObjects on the S3 host"
s3 -X PUT "$EP/old" > /dev/null && s3 -X PUT "$EP/old?website" -d '<WebsiteConfiguration><RedirectAllRequestsTo><HostName>docs.example.com</HostName><Protocol>https</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>' > /dev/null || fail "PUT redirect website"
expect "301 https://docs.example.com/a/b.html " old /a/b.html
echo "ok: a redirecting bucket sends every path to the other host"

kill $SERVER; wait $SERVER 2>/dev/null; start
expect "200  page index.html" docs /
s3 -X DELETE "$EP/docs?website" > /dev/null || fail "DELETE website"
expect "404 *NoSuchWebsiteConfiguration*" docs /
echo "ok: the configuration survives a restart and DELETE ?website removes it"
