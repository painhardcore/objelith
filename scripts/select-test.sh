#!/usr/bin/env bash
# S3 Select end to end through boto3, which checks the event stream's framing and checksums:
# CSV and JSON queries over objects large enough to stream in many chunks, aggregates, LIMIT,
# and SQL errors. Needs a Python with boto3, e.g. the s3-tests virtualenv.
#   PYTHON=/tmp/s3t/venv/bin/python scripts/select-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PYTHON=${PYTHON:-python3}
PORT=${PORT:-9640}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
"$PYTHON" -c "import boto3" 2>/dev/null || { echo "FAIL: $PYTHON has no boto3; set PYTHON"; exit 1; }
OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=selkey OBJELITH_SECRET_KEY=selsecret123 "$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
cat > "$WORK/t.py" <<'EOF'
import json, sys, boto3, botocore
s3 = boto3.client("s3", endpoint_url=sys.argv[1], aws_access_key_id="selkey", aws_secret_access_key="selsecret123", region_name="us-east-1")
s3.create_bucket(Bucket="sel")
rows = [(i, f"name {i}", ["Oslo", "Rome, IT", 'Say "hi"'][i % 3]) for i in range(200000)]
csv = "n,name,city\n" + "".join(f'{n},{name},"{city.replace(chr(34), chr(34) * 2)}"\n' for n, name, city in rows)
s3.put_object(Bucket="sel", Key="t.csv", Body=csv.encode())
s3.put_object(Bucket="sel", Key="t.json", Body="".join(json.dumps({"n": n, "c": {"city": city}}) + "\n" for n, _, city in rows).encode())

def select(key, sql, inp, out):
    r = s3.select_object_content(Bucket="sel", Key=key, Expression=sql, ExpressionType="SQL", InputSerialization=inp, OutputSerialization=out)
    data, stats, end = b"", None, False
    for e in r["Payload"]:
        data += e.get("Records", {}).get("Payload", b"")
        stats = e.get("Stats", {}).get("Details", stats)
        end = end or "End" in e
    assert end and stats["BytesScanned"] > 0, (end, stats)
    return data.decode()

CSV_IN = {"CSV": {"FileHeaderInfo": "USE"}}
got = select("t.csv", "SELECT COUNT(*), SUM(CAST(n AS INT)) FROM S3Object s WHERE CAST(s.n AS INT) % 7 = 0", CSV_IN, {"CSV": {}})
want = [n for n, _, _ in rows if n % 7 == 0]
assert got == f"{len(want)},{sum(want)}\n", got
got = select("t.csv", "SELECT s.name, s.city FROM S3Object s WHERE s.city LIKE 'Rome%' LIMIT 2", CSV_IN, {"JSON": {}})
assert got == '{"name":"name 1","city":"Rome, IT"}\n{"name":"name 4","city":"Rome, IT"}\n', got
got = select("t.csv", "SELECT * FROM S3Object WHERE n = '2'", CSV_IN, {"CSV": {}})
assert got == '2,name 2,"Say ""hi"""\n', got
print("ok: CSV queries over 200000 rows: aggregates, LIKE, LIMIT, quoting")

got = select("t.json", "SELECT s.n FROM S3Object s WHERE s.c.city = 'Oslo' AND s.n >= 199995", {"JSON": {"Type": "LINES"}}, {"JSON": {}})
assert got == '{"n":199995}\n{"n":199998}\n', got
got = select("t.json", "SELECT MAX(s.n), MIN(s.c.city) FROM S3Object s", {"JSON": {"Type": "DOCUMENT"}}, {"CSV": {}})
assert got == "199999,Oslo\n", got
print("ok: JSON queries: paths, aggregates")

try:
    select("t.csv", "SELECT FROM S3Object", CSV_IN, {"CSV": {}})
    raise SystemExit("FAIL: a bad query was accepted")
except botocore.exceptions.ClientError as e:
    assert e.response["Error"]["Code"] == "ParseUnexpectedToken", e.response
try:
    select("t.csv", "SELECT CAST(name AS INT) FROM S3Object", CSV_IN, {"CSV": {}})
    raise SystemExit("FAIL: a failed cast was not reported")
except botocore.exceptions.EventStreamError as e:
    assert "CastFailed" in str(e), e
print("ok: SQL errors answer 400; evaluation errors arrive as error events")
s3.put_object(Bucket="sel", Key="long.csv", Body=b"a\n" + b"x" * (3 << 20))
try:
    select("long.csv", "SELECT * FROM S3Object", CSV_IN, {"CSV": {}})
    raise SystemExit("FAIL: a 3 MiB record was accepted")
except botocore.exceptions.EventStreamError as e:
    assert "OverMaxRecordSize" in str(e), e
print("ok: a record over 1 MiB is refused")
EOF
"$PYTHON" -I "$WORK/t.py" "$EP" 2>&1 || { echo "FAIL: see above"; tail -5 "$WORK/server.log"; exit 1; }
