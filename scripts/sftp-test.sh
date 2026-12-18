#!/usr/bin/env bash
# SFTP end to end with OpenSSH's sftp: login with an access key and its secret over a
# post-quantum key exchange, buckets and directories, a 5 MB file up and down (and resumed),
# what SFTP writes read back over S3 and the reverse, and another account's user refused as S3
# refuses them.
#   scripts/sftp-test.sh     (needs sftp, ssh-keygen and sshpass)
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9570}; SFTP_PORT=${SFTP_PORT:-9571}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=sftpkey OBJELITH_SECRET_KEY=sftpsecret1 OBJELITH_LISTEN=127.0.0.1:$PORT
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
# sftp_as USER PASSWORD [-q|-v]: runs the batch on stdin.
sftp_as() {
  sshpass -p "$2" sftp "${3:--q}" -P "$SFTP_PORT" -o BatchMode=no -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o PubkeyAuthentication=no -b - "$1@127.0.0.1"
}
root() { sftp_as sftpkey sftpsecret1 "$@"; }
ssh-keygen -q -t ed25519 -N '' -f "$WORK/host"
printf '[{"id": "bob", "access_key": "bobkey", "secret_key": "bobsecret1"}]' > "$WORK/users.json"
OBJELITH_USERS_FILE=$WORK/users.json OBJELITH_SFTP_LISTEN=127.0.0.1:$SFTP_PORT OBJELITH_SFTP_HOST_KEY=$WORK/host "$BIN" "$WORK/d1" "$WORK/d2" "$WORK/d3" "$WORK/d4" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done

echo ls | sftp_as sftpkey wrongsecret > /dev/null 2>&1 && fail "a wrong secret logged in"
echo ls | root -v > "$WORK/out" 2>&1
grep -q 'kex: algorithm: mlkem768x25519-sha256' "$WORK/out" || fail "no post-quantum key exchange: $(grep 'kex: algorithm' "$WORK/out")"
echo "ok: a wrong secret is refused; the key exchange is mlkem768x25519"

head -c 5000000 /dev/urandom > "$WORK/big"; echo hello > "$WORK/small"
root > "$WORK/out" 2>&1 <<EOF || fail "session: $(cat "$WORK/out")"
mkdir photos
cd photos
put $WORK/big big.bin
mkdir 2024
put $WORK/small 2024/a.txt
ls -l
ls -l 2024
get big.bin $WORK/big.back
EOF
grep -q '^-rw-r--r-- .* 5000000 .* big\.bin$' "$WORK/out" && grep -q '^drwxr-xr-x .* 2024$' "$WORK/out" && grep -q ' 6 .* a\.txt$' "$WORK/out" || fail "listings: $(cat "$WORK/out")"
cmp -s "$WORK/big" "$WORK/big.back" || fail "the 5 MB file came back different"
truncate -s 1234567 "$WORK/big.back"
echo "reget photos/big.bin $WORK/big.back" | root > /dev/null 2>&1 || fail "reget"
cmp -s "$WORK/big" "$WORK/big.back" || fail "the resumed download differs"
[ "$(s3 "$EP/photos/big.bin" | md5sum)" = "$(md5sum < "$WORK/big")" ] || fail "S3 reads another big.bin"
s3 -X PUT --data-binary "s3 wrote this" "$EP/photos/2024/from%20s3%20%C3%A9.txt" > /dev/null || fail "S3 PUT"
echo "get \"photos/2024/from s3 é.txt\" $WORK/from-s3" | root > /dev/null 2>&1 && [ "$(cat "$WORK/from-s3")" = "s3 wrote this" ] || fail "SFTP get of an S3 object"
echo "ok: buckets and directories; 5 MB up, down and resumed; SFTP and S3 read each other's objects"

echo "rmdir photos/2024" | root > /dev/null 2>&1 && fail "removed a directory with files in it"
echo "rename photos/big.bin photos/moved.bin" | root > /dev/null 2>&1 && fail "rename is not supported"
root > "$WORK/out" 2>&1 <<EOF || fail "removing: $(cat "$WORK/out")"
rm "photos/2024/a.txt"
rm "photos/2024/from s3 é.txt"
mkdir photos/empty
rmdir photos/empty
rmdir photos/2024
ls photos
EOF
grep -qx 'photos/big.bin *' "$WORK/out" || fail "what is left: $(cat "$WORK/out")"
grep -qvx '<Key>big.bin</Key>' <<< "$(s3 "$EP/photos?list-type=2" | grep -o '<Key>[^<]*</Key>')" && fail "keys left over S3: $(s3 "$EP/photos?list-type=2")"
echo "ok: a directory with files stays, empty ones go, files are removed, rename is refused"

echo "ls /photos" | sftp_as bobkey bobsecret1 > /dev/null 2>&1 && fail "bob listed root's bucket"
echo "get photos/big.bin $WORK/stolen" | sftp_as bobkey bobsecret1 > /dev/null 2>&1 && fail "bob read root's object"
echo "put $WORK/small photos/bob.txt" | sftp_as bobkey bobsecret1 > /dev/null 2>&1 && fail "bob wrote to root's bucket"
printf 'mkdir bobs\nput %s bobs/mine.txt\n' "$WORK/small" | sftp_as bobkey bobsecret1 > /dev/null 2>&1 || fail "bob's own bucket"
echo "ok: a user of another account is refused root's bucket and writes to their own"
