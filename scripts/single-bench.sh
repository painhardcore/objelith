#!/usr/bin/env bash
# Compares single S3 servers on one Google Cloud VM: objelith, Silo, RustFS and Garage, one at a
# time in Docker under the same limits, under load from warp and s3anvil on the other cores.
#
#   PROJECT=my-project ARCH=amd64|arm64 scripts/single-bench.sh up DIR   create the VM; DIR has warp and s3anvil for linux/ARCH
#   ARCH=... scripts/single-bench.sh run ARGS...                         run single-bench.py there, detached
#   ARCH=... scripts/single-bench.sh fetch | on COMMAND                  save the results | run a command there
#   ARCH=... scripts/single-bench.sh down                                delete all it made, and check
#
# The VM sits in a network of its own that accepts SSH from this machine's address only, and
# deletes itself after MAX_HOURS, should this machine go away.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
: "${ARCH:=amd64}" "${ZONE:=us-central1-a}" "${MAX_HOURS:=8}"
STATE=$ROOT/target/single-bench-$ARCH NAME=objelith-single-$ARCH
mkdir -p "$STATE"; chmod 700 "$STATE"
# shellcheck disable=SC1091
[ -f "$STATE/env" ] && . "$STATE/env"
: "${PROJECT:?set PROJECT}"
RESULTS=${RESULTS:-$ROOT/cloud-results/$(date +%Y-%m-%d)-single-$ARCH}
gc() { gcloud --project "$PROJECT" --quiet "$@"; }
say() { echo "$(date +%H:%M:%S) $*"; }
SSH=(-i "$STATE/key" -o UserKnownHostsFile="$STATE/known_hosts" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 -o ServerAliveInterval=5 -o LogLevel=ERROR)
on() { ssh -n "${SSH[@]}" "tester@$(cat "$STATE/addr")" "$@"; }

up() {
  local dir=$1 me machine
  [ -f "$STATE/env" ] && { say "$STATE/env exists: run down first"; exit 1; }
  me=$(curl -sS -m 10 https://checkip.amazonaws.com); [[ $me =~ ^[0-9.]+$ ]] || { say "not an IPv4 address: $me"; exit 1; }
  # Four local SSDs: 8 MiB uploads to a server with two cores fill two, and small ones wait for a
  # network disk. One thread per core on x86, so that no two pinned processes share a core; Axion
  # cores have one thread anyway.
  case $ARCH in
    amd64) machine=(--machine-type=n2d-standard-16 --threads-per-core=1 "--min-cpu-platform=AMD Milan" --local-ssd=interface=NVME --local-ssd=interface=NVME --local-ssd=interface=NVME --local-ssd=interface=NVME --image-family=debian-12);;
    arm64) machine=(--machine-type=c4a-standard-16-lssd --image-family=debian-12-arm64);;
  esac
  rm -f "$STATE"/key* "$STATE/known_hosts"; ssh-keygen -q -t ed25519 -N '' -C tester -f "$STATE/key"
  echo "tester:$(cat "$STATE/key.pub")" > "$STATE/ssh-keys"
  for v in PROJECT ZONE RESULTS; do echo "$v=${!v}"; done > "$STATE/env"
  gc compute networks create "$NAME" --subnet-mode=custom --format=none
  gc compute networks subnets create "$NAME" --network="$NAME" --region="${ZONE%-*}" --range=10.10.0.0/24 --format=none
  gc compute firewall-rules create "$NAME-ssh" --network="$NAME" --allow=tcp:22 --source-ranges="$me/32" --format=none
  gc compute instances create "$NAME" --zone="$ZONE" --subnet="$NAME" "${machine[@]}" --image-project=debian-cloud --boot-disk-size=30GB \
    --no-service-account --no-scopes --metadata-from-file=ssh-keys="$STATE/ssh-keys" --metadata=block-project-ssh-keys=TRUE \
    --max-run-duration="${MAX_HOURS}h" --instance-termination-action=DELETE --format=none
  gc compute instances describe "$NAME" --zone="$ZONE" --format='value(networkInterfaces[0].accessConfigs[0].natIP)' > "$STATE/addr"
  for _ in $(seq 40); do on true 2>/dev/null && break; sleep 2; done
  scp -q "${SSH[@]}" "$dir/warp" "$dir/s3anvil" "$ROOT/scripts/single-bench.py" "tester@$(cat "$STATE/addr"):"
  on "set -e; chmod +x warp s3anvil
    for i in 1 2 3 4 5; do sudo apt-get -qq update >/dev/null 2>&1 && sudo DEBIAN_FRONTEND=noninteractive apt-get -qq install -y docker.io mdadm fio curl zstd >/dev/null 2>&1 && break; sleep 3; done
    d=\$(ls /dev/disk/by-id/google-local-nvme-ssd-* | grep -v part)
    sudo mdadm --create /dev/md0 --run --level=0 --raid-devices=\$(echo \$d | wc -w) \$d >/dev/null 2>&1
    sudo mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 /dev/md0; sudo mkdir -p /bench; sudo mount /dev/md0 /bench
    sudo python3 single-bench.py pull; nproc; lscpu | grep 'Model name'; df -h /bench | tail -1"
  say "up"
}

run() { # detached, as it takes hours
  scp -q "${SSH[@]}" "$ROOT/scripts/single-bench.py" "tester@$(cat "$STATE/addr"):"
  on "sudo systemd-run -q --unit bench --working-directory=\$PWD -p StandardOutput=append:\$PWD/run.log -p StandardError=append:\$PWD/run.log python3 -u single-bench.py $*"
}

fetch() { mkdir -p "$RESULTS"; on "sudo tar -czf - -C /home/tester results run.log" | tar -xzf - -C "$RESULTS"; say "saved to $RESULTS"; }

down() {
  local left
  gc compute instances delete "$NAME" --zone="$ZONE" --delete-disks=all || true
  gc compute firewall-rules delete "$NAME-ssh" || true
  gc compute networks subnets delete "$NAME" --region="${ZONE%-*}" || true
  gc compute networks delete "$NAME" || true
  left=$(for k in instances disks networks firewall-rules; do gc compute $k list --format='value(name)'; done | grep "^$NAME" || true)
  [ -z "$left" ] || { say "still there: $left"; exit 1; }
  rm -rf "$STATE"; say "all deleted"
}

cmd=${1:-}; [ $# -gt 0 ] && shift
case $cmd in up | run | fetch | on | down) "$cmd" "$@";; *) sed -n '2,12p' "$0"; exit 1;; esac
