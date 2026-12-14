#!/usr/bin/env bash
# The `mc` client (MinIO's, or Silo's `mcli`) against objelith: each S3 command that docs/src/content/docs/guides/mc.md
# lists as working is run and its effect checked. Prints one line per command; fails if any
# fails.
#   MC=/path/to/mc scripts/mc-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
MC=${MC:-mc}; export MC
PORT=${PORT:-9740}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=; HOOK=
trap 'kill -9 $SERVER $HOOK 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_KMS_SECRET=$(head -c 32 /dev/urandom | base64) OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_HOOK=http://127.0.0.1:$((PORT + 1))/
"$BIN" "$WORK/d1" "$WORK/d2" "$WORK/d3" "$WORK/d4" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
export MC_CONFIG_DIR=$WORK/mc
mkdir -p "$WORK/bin"; printf '#!/bin/sh\nexec "$MC" --config-dir "$MC_CONFIG_DIR" --no-color "$@"\n' > "$WORK/bin/mc"; chmod +x "$WORK/bin/mc"
export PATH=$WORK/bin:$PATH
FAILED=0
check() { # name command... ; the command's status decides
  local name=$1; shift
  if timeout 60 "$@" > "$WORK/out" 2>&1; then echo "ok    $name"; else echo "FAIL  $name: $(tail -2 "$WORK/out" | tr '\n' ' ')"; FAILED=1; fi
}
has() { grep -q -- "$1" "$WORK/out"; }

mc alias set o "$EP" rootkey rootsecret123 > /dev/null || { echo "FAIL alias set"; exit 1; }
seq 1 200000 > "$WORK/big.txt"; echo hello > "$WORK/a.txt"; mkdir -p "$WORK/tree/sub"; echo x > "$WORK/tree/x"; echo y > "$WORK/tree/sub/y"
printf 'name,age\nann,31\nbob,42\n' > "$WORK/people.csv"

check "mb"                 mc mb o/bkt
check "mb --with-lock"     mc mb --with-lock o/locked
check "ls"                 sh -c "mc ls o | grep -q bkt/"
check "cp (upload)"        mc cp "$WORK/a.txt" o/bkt/a.txt
check "cp (multipart)"     sh -c "head -c 70000000 /dev/urandom > '$WORK/large' && mc cp '$WORK/large' o/bkt/large"
check "cp (server-side)"   mc cp o/bkt/a.txt o/bkt/copy.txt
check "cp (download)"      sh -c "mc cp o/bkt/large '$WORK/large.back' && cmp '$WORK/large' '$WORK/large.back'"
check "cp --attr"          mc cp --attr "Cache-Control=max-age=60;x-amz-meta-color=blue" "$WORK/a.txt" o/bkt/attr.txt
check "cat"                sh -c "mc cat o/bkt/a.txt | grep -qx hello"
check "head"               sh -c "mc cp '$WORK/big.txt' o/bkt/big.txt >/dev/null && mc head -n 2 o/bkt/big.txt | tr '\n' ' ' | grep -qx '1 2 '"
check "stat"               sh -c "mc stat o/bkt/attr.txt | grep -qi blue"
check "pipe"               sh -c "echo piped | mc pipe o/bkt/piped.txt && mc cat o/bkt/piped.txt | grep -qx piped"
check "mirror"             sh -c "mc mirror '$WORK/tree' o/bkt/tree && mc ls --recursive o/bkt/tree | grep -q sub/y"
check "find"               sh -c "mc find o/bkt --name '*.txt' | grep -q copy.txt"
check "du"                 mc du o/bkt
check "tree"               mc tree o/bkt
check "diff"               mc diff "$WORK/tree" o/bkt/tree
check "mv"                 sh -c "mc mv o/bkt/copy.txt o/bkt/moved.txt && ! mc stat o/bkt/copy.txt"
check "tag set/list"       sh -c "mc tag set o/bkt/a.txt 'team=data&env=prod' && mc tag list o/bkt/a.txt | grep -q team"
check "tag remove"         mc tag remove o/bkt/a.txt
check "tag (bucket)"       sh -c "mc tag set o/bkt 'owner=ops' && mc tag list o/bkt | grep -q owner"
check "version enable/info" sh -c "mc version enable o/bkt && mc version info o/bkt | grep -qi enabled"
check "ls --versions"      sh -c "mc cp '$WORK/big.txt' o/bkt/a.txt >/dev/null && mc ls --versions o/bkt/a.txt | grep -c a.txt | grep -qx 2"
check "rm (delete marker)" sh -c "mc rm o/bkt/a.txt && mc ls --versions o/bkt/a.txt | grep -q DEL"
check "undo"               sh -c "mc undo o/bkt/a.txt && mc stat o/bkt/a.txt"
check "rm --versions"      sh -c "mc rm --versions --force o/bkt/a.txt && ! mc ls --versions o/bkt/a.txt | grep -q a.txt"
check "retention set/info" sh -c "mc cp '$WORK/a.txt' o/locked/r.txt >/dev/null && mc retention set governance 1d o/locked/r.txt && mc retention info o/locked/r.txt | grep -qi governance"
check "retention (default)" sh -c "mc retention set --default compliance 1d o/locked && mc retention info --default o/locked | grep -qi compliance"
check "legalhold set/info" sh -c "mc legalhold set o/locked/r.txt && mc legalhold info o/locked/r.txt | grep -qi on"
check "locked rm refused"  sh -c "vid=\$(mc stat --json o/locked/r.txt | sed -n 's/.*\"versionID\":\"\\([^\"]*\\)\".*/\\1/p'); ! mc rm --version-id \"\$vid\" o/locked/r.txt"
check "ilm rule add/ls"    sh -c "mc ilm rule add --expire-days 30 --prefix logs/ o/bkt && mc ilm rule ls o/bkt | grep -q logs/"
check "ilm rule rm"        sh -c "id=\$(mc ilm rule ls --json o/bkt | sed -n 's/.*\"ID\":\"\\([^\"]*\\)\".*/\\1/p' | head -1); mc ilm rule rm --id \"\$id\" o/bkt"
check "anonymous set/get"  sh -c "mc anonymous set download o/bkt && mc anonymous get o/bkt | grep -qi download && curl -sf $EP/bkt/piped.txt | grep -qx piped"
check "anonymous set none" sh -c "mc anonymous set none o/bkt && ! curl -sf $EP/bkt/piped.txt"
check "anonymous set-json" sh -c "mc anonymous get-json o/bkt > '$WORK/p.json'; mc anonymous set download o/bkt && mc anonymous get-json o/bkt > '$WORK/p.json' && mc anonymous set none o/bkt && mc anonymous set-json '$WORK/p.json' o/bkt"
check "share download"     sh -c "url=\$(mc share download --json o/bkt/piped.txt | sed -n 's/.*\"share\":\"\\([^\"]*\\)\".*/\\1/p'); curl -sf \"\$url\" | grep -qx piped"
check "encrypt set/info"   sh -c "mc encrypt set sse-s3 o/bkt && mc encrypt info o/bkt | grep -qi sse-s3"
check "encrypt clear"      mc encrypt clear o/bkt
check "cp --enc-c (SSE-C)" sh -c "k=o/bkt/ssec.txt=\$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \\n'); mc cp --enc-c \"\$k\" '$WORK/a.txt' o/bkt/ssec.txt && mc cat --enc-c \"\$k\" o/bkt/ssec.txt | grep -qx hello"
check "admin encryption"   sh -c "mc encrypt set sse-kms app-key o/bkt && mc cp '$WORK/a.txt' o/bkt/kms.txt >/dev/null && OBJELITH_ENDPOINT=$EP '$BIN' admin encryption | jq -e '.configured and .test == \"ok\" and any(.buckets[]; .bucket == \"bkt\" and .key == \"app-key\") and any(.versions[]; .key == \"app-key\" and .versions >= 1) and any(.versions[]; .encryption == \"SSE-C\")' && mc encrypt clear o/bkt"
check "sql (S3 Select)"    sh -c "mc cp '$WORK/people.csv' o/bkt/people.csv >/dev/null && mc sql --csv-input 'fh=USE' --query \"select name from S3Object where cast(age as int) > 40\" o/bkt/people.csv | grep -qx bob"
check "sql (gzip input)"    sh -c "gzip -c '$WORK/people.csv' > '$WORK/people.csv.gz' && mc cp '$WORK/people.csv.gz' o/bkt/people.csv.gz >/dev/null && mc sql --compression GZIP --csv-input 'fh=USE' --query \"select name from S3Object where cast(age as int) > 40\" o/bkt/people.csv.gz | grep -qx bob"
check "sql (Parquet input)" sh -c "mc cp '$(dirname "$0")/../fuzz/seeds/parquet/snappy.parquet' o/bkt/rows.parquet >/dev/null && mc sql --query \"select count(*) from S3Object s where s.city = 'Rome' and s.small > 90\" o/bkt/rows.parquet | grep -qx 6"
check "event add/ls/rm"    sh -c "mc event add o/bkt arn:objelith:sqs::HOOK:webhook --event put --prefix in/ && mc event ls o/bkt | grep -q HOOK && mc event rm o/bkt arn:objelith:sqs::HOOK:webhook --event put --prefix in/ && ! mc event ls o/bkt | grep -q HOOK"
check "cors set/get"       sh -c "printf '<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>' > '$WORK/cors.xml' && mc cors set o/bkt '$WORK/cors.xml' && mc cors get o/bkt | grep -q GET"
check "rm --recursive"     sh -c "mc rm --recursive --force --versions o/bkt/tree && ! mc ls o/bkt/tree/ | grep -q ."
check "rb --force"         mc rb --force o/bkt
[ $FAILED = 0 ] && echo "mc-test: ok"
exit $FAILED
