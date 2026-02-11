#!/bin/bash
# Runs the Ceph s3-tests suite against a fresh objelith server.
#   scripts/s3-tests.sh <work-dir> [pytest -k expression]
# The work dir holds the s3-tests checkout, a Python venv and the results (results.xml, results.log).
# Every s3-tests user gets the same credentials, since objelith has one: tests of permissions
# between users fail by design.
set -euo pipefail
WORK=$(realpath -m "$1")
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-8000}
mkdir -p "$WORK"

[ -d "$WORK/s3-tests" ] || git clone -q --depth 1 https://github.com/ceph/s3-tests.git "$WORK/s3-tests"
if [ ! -x "$WORK/venv/bin/pytest" ]; then
  python3 -m venv "$WORK/venv"
  "$WORK/venv/bin/pip" install -q boto3 botocore munch gevent isodate requests pytz httplib2 lxml pytest pytest-timeout PyYAML
fi

user() { printf '[%s]\ndisplay_name = %s\nuser_id = %s\nemail = %s@example.com\naccess_key = testkey\nsecret_key = testsecret123\n%s\n' "$1" "$2" "$2" "$2" "${3:-}"; }
{
  printf '[DEFAULT]\nhost = 127.0.0.1\nport = %s\nis_secure = False\nssl_verify = False\nlc_debug_interval = 10\n\n' "$PORT"
  printf '[fixtures]\nbucket prefix = s3t-{random}-\niam name prefix = s3-tests-\niam path prefix = /s3-tests/\n\n'
  user "s3 main" objelith "api_name = default"
  user "s3 alt" alt
  user "s3 tenant" tenant "tenant = testx"
  user iam iam
  user "iam root" root "account_id = RGW11111111111111111"
  user "iam alt root" altroot "account_id = RGW22222222222222222"
} > "$WORK/s3tests.conf"

rm -rf "$WORK/data"
# Lifecycle tests count a day as lc_debug_interval seconds. SSE-S3 and SSE-KMS need a server secret.
OBJELITH_KMS_SECRET=$(head -c 32 /dev/urandom | base64) OBJELITH_LIFECYCLE_DAY_SECS=10 OBJELITH_ACCESS_KEY=testkey OBJELITH_SECRET_KEY=testsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT "$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 &
SERVER=$!
trap 'kill $SERVER' EXIT
sleep 0.5

cd "$WORK/s3-tests"
S3TEST_CONF="$WORK/s3tests.conf" "$WORK/venv/bin/python" -m pytest s3tests/functional/test_s3.py -q -p no:cacheprovider \
  --timeout 180 --junitxml="$WORK/results.xml" ${2:+-k "$2"} > "$WORK/results.log" 2>&1 || true
tail -1 "$WORK/results.log"
