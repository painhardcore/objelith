#!/usr/bin/env bash
# Bucket inventory end to end: a configuration is stored, listed and refused when it asks for
# what is not supported. Delivered at once through the admin API, a report of every version
# lands in the destination as gzipped CSV, with a manifest whose checksum and file sums hold and
# whose rows match the bucket. Parquet and ORC reports read back in pyarrow and DuckDB with typed
# columns. With a 2-second day, a daily report of current objects comes by itself. A deleted
# configuration is gone.
#   PYTHON=/path/to/venv/bin/python scripts/inventory-test.sh
# The Python needs pyarrow and duckdb.
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PYTHON=${PYTHON:-python3}
PORT=${PORT:-9560}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=invkey OBJELITH_SECRET_KEY=invsecret1 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_INVENTORY_DAY_SECS=2
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done

s3 -X PUT "$EP/photos" > /dev/null && s3 -X PUT "$EP/reports" > /dev/null || fail "create buckets"
s3 -X PUT "$EP/photos?versioning" -d '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>' > /dev/null
echo one | s3 -T - "$EP/photos/a%20b.jpg" > /dev/null
echo two | s3 -T - "$EP/photos/a%20b.jpg" > /dev/null
echo three | s3 -T - "$EP/photos/trip/c.jpg" > /dev/null
s3 -X DELETE "$EP/photos/trip/c.jpg" > /dev/null

config() { # id versions frequency
  echo "<InventoryConfiguration><Destination><S3BucketDestination><Bucket>arn:aws:s3:::reports</Bucket><Format>CSV</Format><Prefix>inv</Prefix></S3BucketDestination></Destination><IsEnabled>true</IsEnabled><Id>$1</Id><IncludedObjectVersions>$2</IncludedObjectVersions><OptionalFields><Field>ETag</Field><Field>Size</Field><Field>EncryptionStatus</Field></OptionalFields><Schedule><Frequency>$3</Frequency></Schedule></InventoryConfiguration>"
}
s3 -X PUT "$EP/photos?inventory&id=all" -d "$(config all All Weekly)" > /dev/null || fail "PUT inventory"
grep -q "<IncludedObjectVersions>All</IncludedObjectVersions>" <<< "$(s3 "$EP/photos?inventory&id=all")" || fail "GET inventory"
s3 -X PUT "$EP/photos?inventory&id=json" -d "$(config json All Weekly | sed 's/CSV/JSON/')" > /dev/null 2>&1 && fail "accepted JSON"
s3 -X PUT "$EP/photos?inventory&id=x" -d "$(config all All Weekly)" > /dev/null 2>&1 && fail "accepted an Id that differs from the id parameter"
echo "ok: a configuration is stored and read back; an unknown format and a mismatched Id are refused"

manifest=$("$BIN" admin inventory-run photos all | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["manifest"])' 2>/dev/null) || fail "inventory-run"
s3 -o "$WORK/manifest.json" "$EP/reports/$manifest" || fail "GET manifest"
s3 -o "$WORK/checksum" "$EP/reports/${manifest%.json}.checksum" || fail "GET manifest.checksum"
[ "$(md5sum < "$WORK/manifest.json" | cut -d' ' -f1)" = "$(cat "$WORK/checksum")" ] || fail "manifest.checksum differs"
python3 -I - "$WORK/manifest.json" > "$WORK/files" <<'EOF' 2>/dev/null || fail "manifest: $(cat "$WORK/manifest.json")"
import json, sys
m = json.load(open(sys.argv[1]))
assert m["sourceBucket"] == "photos" and m["destinationBucket"] == "arn:aws:s3:::reports" and m["fileFormat"] == "CSV", m
assert m["fileSchema"] == "Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, ETag, EncryptionStatus", m["fileSchema"]
for f in m["files"]:
    print(f["key"], f["MD5checksum"])
EOF
: > "$WORK/rows"
while read -r key sum; do
  s3 -o "$WORK/part.gz" "$EP/reports/$key" || fail "GET $key"
  [ "$(md5sum < "$WORK/part.gz" | cut -d' ' -f1)" = "$sum" ] || fail "MD5 of $key"
  gunzip -c "$WORK/part.gz" >> "$WORK/rows"
done < "$WORK/files"
[ "$(wc -l < "$WORK/rows")" = 4 ] || fail "rows: $(cat "$WORK/rows")"
grep -q '^"photos","a+b.jpg","[0-9a-f]*","true","false","4","[0-9a-f]*","NOT-SSE"$' "$WORK/rows" || fail "row of a b.jpg: $(cat "$WORK/rows")"
grep -q '^"photos","trip%2Fc.jpg","[0-9a-f]*","true","true","","",""$' "$WORK/rows" || fail "delete marker row: $(cat "$WORK/rows")"
echo "ok: a report of 4 versions with matching manifest checksum and file MD5s, keys encoded as S3 encodes them"

s3 -X PUT "$EP/photos?inventory&id=pq" -d "$(config pq All Weekly | sed 's/CSV/Parquet/')" > /dev/null || fail "PUT Parquet inventory"
grep -q "<Format>Parquet</Format>" <<< "$(s3 "$EP/photos?inventory&id=pq")" || fail "GET Parquet inventory"
manifest=$("$BIN" admin inventory-run photos pq | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["manifest"])' 2>/dev/null) || fail "inventory-run Parquet"
s3 -o "$WORK/manifest.json" "$EP/reports/$manifest" || fail "GET Parquet manifest"
read -r key sum < <(python3 -I -c 'import json,sys; m = json.load(open(sys.argv[1])); assert m["fileFormat"] == "Parquet", m; [print(f["key"], f["MD5checksum"]) for f in m["files"]]' "$WORK/manifest.json" 2>/dev/null)
[ -n "${key:-}" ] || fail "Parquet manifest: $(cat "$WORK/manifest.json")"
s3 -o "$WORK/report.parquet" "$EP/reports/$key" || fail "GET $key"
[ "$(md5sum < "$WORK/report.parquet" | cut -d' ' -f1)" = "$sum" ] || fail "MD5 of $key"
"$PYTHON" -I - "$WORK/report.parquet" <<'EOF' || fail "the Parquet report does not read back"
import sys
import duckdb, pyarrow.parquet as pq
t = pq.read_table(sys.argv[1])
assert t.column_names == ["bucket", "key", "version_id", "is_latest", "is_delete_marker", "size", "e_tag", "encryption_status"], t.column_names
assert str(t.schema.field("size").type) == "int64" and str(t.schema.field("is_latest").type) == "bool", t.schema
rows = t.to_pylist()
assert sorted(r["key"] for r in rows) == ["a b.jpg", "a b.jpg", "trip/c.jpg", "trip/c.jpg"], rows
latest = next(r for r in rows if r["key"] == "a b.jpg" and r["is_latest"])
assert latest["size"] == 4 and latest["encryption_status"] == "NOT-SSE" and latest["bucket"] == "photos", latest
marker = next(r for r in rows if r["is_delete_marker"])
assert marker["key"] == "trip/c.jpg" and marker["size"] is None and marker["e_tag"] is None, marker
counted = duckdb.sql(f"select count(*), sum(size) from read_parquet('{sys.argv[1]}')").fetchall()[0]
assert counted == (4, 4 + 4 + 6), counted
EOF
s3 -X DELETE "$EP/photos?inventory&id=pq" > /dev/null || fail "DELETE Parquet inventory"
echo "ok: a Parquet report reads back in pyarrow and DuckDB: 4 typed rows, keys as written, nulls for the delete marker"

s3 -X PUT "$EP/photos?inventory&id=orc" -d "$(config orc All Weekly | sed 's/CSV/ORC/; s|<Field>ETag</Field>|<Field>LastModifiedDate</Field><Field>ETag</Field>|')" > /dev/null || fail "PUT ORC inventory"
manifest=$("$BIN" admin inventory-run photos orc | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["manifest"])' 2>/dev/null) || fail "inventory-run ORC"
s3 -o "$WORK/manifest.json" "$EP/reports/$manifest" || fail "GET ORC manifest"
read -r key sum < <(python3 -I -c 'import json,sys; m = json.load(open(sys.argv[1])); assert m["fileFormat"] == "ORC", m; [print(f["key"], f["MD5checksum"]) for f in m["files"]]' "$WORK/manifest.json" 2>/dev/null)
[ -n "${key:-}" ] || fail "ORC manifest: $(cat "$WORK/manifest.json")"
s3 -o "$WORK/report.orc" "$EP/reports/$key" || fail "GET $key"
[ "$(md5sum < "$WORK/report.orc" | cut -d' ' -f1)" = "$sum" ] || fail "MD5 of $key"
"$PYTHON" -I - "$WORK/report.orc" "$WORK/manifest.json" <<'EOF' || fail "the ORC report does not read back"
import datetime, json, sys
import pyarrow.orc as orc
t = orc.read_table(sys.argv[1])
assert str(t.schema).replace("\n", ",").replace(": ", ":") == "bucket:string,key:string,version_id:string,is_latest:bool,is_delete_marker:bool,size:int64,last_modified_date:timestamp[ns],e_tag:string,encryption_status:string", t.schema
assert json.load(open(sys.argv[2]))["fileSchema"] == "struct<bucket:string,key:string,version_id:string,is_latest:boolean,is_delete_marker:boolean,size:bigint,last_modified_date:timestamp,e_tag:string,encryption_status:string>"
rows = t.to_pylist()
assert sorted(r["key"] for r in rows) == ["a b.jpg", "a b.jpg", "trip/c.jpg", "trip/c.jpg"], rows
latest = next(r for r in rows if r["key"] == "a b.jpg" and r["is_latest"])
assert latest["size"] == 4 and latest["encryption_status"] == "NOT-SSE" and latest["bucket"] == "photos", latest
age = datetime.datetime.now(datetime.UTC).replace(tzinfo=None) - latest["last_modified_date"]
assert datetime.timedelta(0) < age < datetime.timedelta(minutes=5), latest
marker = next(r for r in rows if r["is_delete_marker"])
assert marker["key"] == "trip/c.jpg" and marker["size"] is None and marker["e_tag"] is None and marker["last_modified_date"] is not None, marker
assert sum(r["size"] or 0 for r in rows) == 4 + 4 + 6, rows
EOF
s3 -X DELETE "$EP/photos?inventory&id=orc" > /dev/null || fail "DELETE ORC inventory"
echo "ok: an ORC report reads back in pyarrow: 4 typed rows with timestamps, keys as written, nulls for the delete marker"

s3 -X PUT "$EP/photos?inventory&id=daily" -d "$(config daily Current Daily)" > /dev/null || fail "PUT daily"
for _ in $(seq 100); do grep -q "manifest.json" <<< "$(s3 "$EP/reports?list-type=2&prefix=inv/photos/daily/")" && break; sleep 0.1; done
key=$(s3 "$EP/reports?list-type=2&prefix=inv/photos/daily/data/" | grep -o "<Key>[^<]*</Key>" | head -n 1 | sed 's/<[^>]*>//g')
[ -n "$key" ] || fail "no scheduled report"
[ "$(s3 "$EP/reports/$key" | gunzip -c | cut -d, -f2 | tr '\n' ' ')" = '"a+b.jpg" ' ] || fail "current report: $(s3 "$EP/reports/$key" | gunzip -c)"
echo "ok: a daily report of current objects came by itself, without the deleted key"

[ "$(s3 "$EP/photos?inventory" | grep -o "<Id>[^<]*</Id>" | tr '\n' ' ')" = "<Id>all</Id> <Id>daily</Id> " ] || fail "list"
s3 -X DELETE "$EP/photos?inventory&id=all" > /dev/null || fail "DELETE"
gone=$(s3 "$EP/photos?inventory&id=all" 2>&1)
grep -q NoSuchConfiguration <<< "$gone" || fail "deleted configuration still there: $gone"
echo "ok: both configurations listed; a deleted one is gone"
