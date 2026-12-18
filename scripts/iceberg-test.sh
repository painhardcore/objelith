#!/usr/bin/env bash
# The Iceberg REST catalog with real clients. PyIceberg: namespaces and their properties,
# create, append, scan, schema evolution, row deletes, a staged create, a stale commit refused
# with 409, rename (also two at once), drop and purge, all of which survive a restart; a
# read-only user may load but not create. DuckDB's iceberg extension then attaches the catalog and reads a table.
#   PYTHON=/path/to/venv/bin/python scripts/iceberg-test.sh
# The Python needs pyiceberg[pyarrow,duckdb]; DuckDB downloads its iceberg extension.
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PYTHON=${PYTHON:-python3}
PORT=${PORT:-9760}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ENDPOINT=$EP
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "$WORK/d1" "$WORK/d2" "$WORK/d3" "$WORK/d4" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
start
curl -sf -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -X PUT "$EP/whouse" || fail "create warehouse bucket"
"$BIN" admin user-add reader readerkey readersecret1 readonly > /dev/null || fail "add reader"

# Without a token, nothing; with wrong keys, no token.
[ "$(curl -s -o /dev/null -w '%{http_code}' "$EP/_iceberg/v1/config?warehouse=whouse")" = 401 ] || fail "config without a token"
[ "$(curl -s -o /dev/null -w '%{http_code}' -d grant_type=client_credentials -d client_id=rootkey -d client_secret=wrong "$EP/_iceberg/v1/oauth/tokens")" = 401 ] || fail "token for a wrong secret"

cat > "$WORK/client.py" <<'EOF'
import os, sys
from concurrent.futures import ThreadPoolExecutor
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import ForbiddenError, NamespaceNotEmptyError, NoSuchTableError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

EP = os.environ["EP"]
def catalog(ak, sk):
    return load_catalog("o", **{"type": "rest", "uri": EP + "/_iceberg", "credential": f"{ak}:{sk}", "warehouse": "s3://whouse",
                               "s3.access-key-id": ak, "s3.secret-access-key": sk, "s3.region": "us-east-1"})
cat = catalog("rootkey", "rootsecret123")
phase = sys.argv[1]
rows = lambda ids, regions: pa.table({"id": pa.array(ids, pa.int64()), "region": pa.array(regions, pa.string())})

if phase == "write":
    cat.create_namespace("sales", {"owner": "ops"})
    cat.create_namespace(("sales", "eu"))
    assert ("sales",) in cat.list_namespaces() and ("sales", "eu") in cat.list_namespaces("sales")
    cat.update_namespace_properties("sales", removals={"owner"}, updates={"team": "data"})
    assert cat.load_namespace_properties("sales") == {"team": "data"}

    schema = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "region", StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region"))
    t = cat.create_table("sales.orders", schema=schema, partition_spec=spec)
    try:
        cat.create_table("sales.orders", schema=schema); raise SystemExit("created a table twice")
    except TableAlreadyExistsError: pass
    t.append(rows([1, 2, 3], ["eu", "us", "eu"]))
    stale = cat.load_table("sales.orders")
    old = stale.metadata.current_snapshot_id
    t.append(rows([4], ["us"]))
    # The stale handle's commit is refused with 409; PyIceberg then refreshes and retries.
    stale.append(rows([99], ["xx"]))
    import requests
    tok = requests.post(EP + "/_iceberg/v1/oauth/tokens", data={"grant_type": "client_credentials", "client_id": "rootkey", "client_secret": "rootsecret123"}).json()["access_token"]
    r = requests.post(EP + "/_iceberg/v1/whouse/namespaces/sales/tables/orders", headers={"Authorization": "Bearer " + tok},
                      json={"requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": old}], "updates": []})
    assert r.status_code == 409 and r.json()["error"]["type"] == "CommitFailedException", r.text
    # A commit that changes nothing writes no new metadata file.
    before = cat.load_table("sales.orders").metadata_location
    r = requests.post(EP + "/_iceberg/v1/whouse/namespaces/sales/tables/orders", headers={"Authorization": "Bearer " + tok}, json={"requirements": [], "updates": []})
    assert r.status_code == 200 and r.json()["metadata-location"] == before, r.text

    with t.update_schema() as u:
        u.add_column("note", StringType())
    t.append(pa.table({"id": pa.array([5], pa.int64()), "region": pa.array(["eu"]), "note": pa.array(["new"])}))
    t.delete("id = 2")
    got = cat.load_table("sales.orders").scan().to_arrow().sort_by("id")
    assert got["id"].to_pylist() == [1, 3, 4, 5, 99], got
    assert got["note"].to_pylist() == [None, None, None, "new", None]
    assert len(cat.load_table("sales.orders").history()) >= 4

    # A staged create: the table exists only once its transaction commits.
    with cat.create_table_transaction("sales.staged", schema=schema) as txn:
        txn.append(rows([7], ["eu"]))
    assert cat.load_table("sales.staged").scan().to_arrow().num_rows == 1

    cat.create_table("sales.scratch", schema=schema)
    cat.rename_table("sales.scratch", "sales.eu.renamed")
    assert ("sales", "eu", "renamed") in cat.list_tables(("sales", "eu"))
    try:
        cat.load_table("sales.scratch"); raise SystemExit("the old name still loads")
    except NoSuchTableError: pass
    try:
        cat.drop_namespace(("sales", "eu")); raise SystemExit("dropped a namespace with a table")
    except NamespaceNotEmptyError: pass

    # Of two renames at once one wins, and the other leaves nothing under its name.
    def rename(c, to):
        try: c.rename_table("sales.raced", to); return 1
        except Exception: return 0
    for i in range(20):
        cat.create_table("sales.raced", schema=schema)
        with ThreadPoolExecutor(2) as pool:
            won = sum(pool.map(rename, (cat, catalog("rootkey", "rootsecret123")), (f"sales.eu.a{i}", f"sales.eu.b{i}")))
        names = [t for t in cat.list_tables("sales") + cat.list_tables("sales.eu") if t[-1] in ("raced", f"a{i}", f"b{i}")]
        assert won == 1 and len(names) == 1, f"{won} renames succeeded, the table is at {names}"
        cat.drop_table(names[0])
    cat.purge_table("sales.eu.renamed")
    cat.drop_namespace(("sales", "eu"))

    reader = catalog("readerkey", "readersecret1")
    assert reader.load_table("sales.orders").scan().to_arrow().num_rows == 5
    try:
        reader.create_table("sales.nope", schema=schema); raise SystemExit("a read-only user created a table")
    except ForbiddenError: pass
    print("pyiceberg write ok")

if phase == "read":
    assert set(cat.list_tables("sales")) == {("sales", "orders"), ("sales", "staged")}, cat.list_tables("sales")
    got = cat.load_table("sales.orders").scan(row_filter="region = 'eu'").to_arrow().sort_by("id")
    assert got["id"].to_pylist() == [1, 3, 5], got
    cat.drop_table("sales.staged")
    assert cat.list_tables("sales") == [("sales", "orders")]
    print("pyiceberg read after restart ok")

if phase == "duckdb":
    import duckdb
    host = EP.removeprefix("http://")
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
    con.execute(f"CREATE SECRET (TYPE s3, KEY_ID 'rootkey', SECRET 'rootsecret123', ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')")
    con.execute(f"ATTACH 'whouse' AS lake (TYPE iceberg, ENDPOINT '{EP}/_iceberg', CLIENT_ID 'rootkey', CLIENT_SECRET 'rootsecret123', OAUTH2_SERVER_URI '{EP}/_iceberg/v1/oauth/tokens', ACCESS_DELEGATION_MODE 'none')")
    got = con.execute("SELECT id FROM lake.sales.orders ORDER BY id").fetchall()
    assert got == [(1,), (3,), (4,), (5,), (99,)], got
    print("duckdb ok")
EOF
EP=$EP "$PYTHON" -I "$WORK/client.py" write || fail "pyiceberg"
kill -9 $SERVER; wait $SERVER 2> /dev/null; start
EP=$EP "$PYTHON" -I "$WORK/client.py" read || fail "pyiceberg after a restart"
EP=$EP "$PYTHON" -I "$WORK/client.py" duckdb || fail "duckdb"
echo "iceberg-test: ok"
