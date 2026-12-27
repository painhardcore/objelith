#!/usr/bin/env bash
# Tests a cluster on real Google Cloud VMs, for what localhost can't show: network cuts, latency
# and loss between nodes, all machines crashing at once, rebuilding a wiped node, and hours of load.
# Every acknowledged write is read back through every node after each fault (cloud-load.py).
#
#   PROJECT=my-project scripts/cloud-test.sh up BINARY.tar.gz     create the VMs and the cluster
#   scripts/cloud-test.sh check | bench | upgrade TAR | fault NAME | wipe | soak SECONDS | soak-end | state
#   scripts/cloud-test.sh down                                    delete all it made, and check
#
# Faults: kill-leader kill-follower cut-leader cut-follower cut-leader-in cut-leader-out
#         rtt-1 rtt-5 rtt-20 loss-1 crash-all none
# DISKS=2 gives each node two disks: 3 data + 3 parity shards on 3 nodes, instead of 2 + 1.
# NODES=12 NODE_TYPE=n2d-standard-2 CLIENT_TYPE=n2d-highcpu-16 needs a paid account's quota.
# Every measurement goes to RESULTS (cloud-results/<date> by default): each request as CSV, raw
# iperf3 and fio output, metrics of every node around each fault, server logs and all that this prints.
# The VMs sit in a network of their own that accepts SSH from this machine's address only, and
# delete themselves after MAX_HOURS, should this machine go away.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
STATE=${STATE:-$ROOT/target/cloud-test}; mkdir -p "$STATE"; chmod 700 "$STATE"
# shellcheck disable=SC1091
[ -f "$STATE/env" ] && . "$STATE/env"
: "${PROJECT:?set PROJECT}" "${ZONE:=us-central1-a}" "${NODES:=3}" "${NODE_TYPE:=e2-standard-2}" "${CLIENT_TYPE:=e2-standard-2}" "${DISKS:=1}" "${DISK_GB:=50}" "${MAX_HOURS:=14}"
RESULTS=${RESULTS:-$ROOT/cloud-results/$(date +%Y-%m-%d)-${NODES}n}; mkdir -p "$RESULTS"
NAME=objelith-test REGION=${ZONE%-*}
MOUNTS=/data DIRS=/data/d # of one node; further disks are /data2, /data3, ...
for ((d = 2; d <= DISKS; d++)); do MOUNTS+=" /data$d" DIRS+=" /data$d/d"; done
gc() { gcloud --project "$PROJECT" --quiet "$@"; }
say() { echo "$(date +%H:%M:%S) $*"; }
fail() { say "FAIL: $*"; exit 1; }
ip() { echo "10.10.0.$((10 + $1))"; } # node 0 is the client
hosts() { local h; h=$(for n in $(seq "$NODES"); do ip "$n"; done | paste -sd, -); echo "$h"; }
addr() { awk -v n="$1" '$1 == n { print $2 }' "$STATE/addrs"; }
on() { # node command...
  local n=$1; shift
  ssh -n -i "$STATE/key" -o IdentitiesOnly=yes -o UserKnownHostsFile="$STATE/known_hosts" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 \
    -o ServerAliveInterval=5 -o ServerAliveCountMax=3 -o LogLevel=ERROR -o ControlMaster=auto -o ControlPath="/tmp/oct-%C" -o ControlPersist=60 \
    "tester@$(addr "$n")" "$@"
}
put() { scp -q -i "$STATE/key" -o IdentitiesOnly=yes -o UserKnownHostsFile="$STATE/known_hosts" -o StrictHostKeyChecking=accept-new "$2" "tester@$(addr "$1"):$3"; }
each() { local p=() n rc=0; for n in $(seq "$NODES"); do on "$n" "$@" & p+=($!); done; for n in "${p[@]}"; do wait "$n" || rc=1; done; return $rc; }
client() { on 0 "set -a; . ./creds; set +a; $*"; }
load() { put 0 "$ROOT/scripts/cloud-load.py" load.py; client "python3 load.py $1 --hosts $(hosts) ${*:2}"; }

fetch() { local f; for f in "$@"; do client "cat $f" > "$RESULTS/$f" || say "FAIL: could not save $f"; done; }
metrics() { # label
  local n p=(); for n in $(seq "$NODES"); do on "$n" "curl -s -m 5 localhost:9000/_metrics" > "$RESULTS/$1.node$n.prom" & p+=($!); done; wait "${p[@]}"
}
healthy() { # seconds: until every node takes writes
  client "for i in \$(seq $(($1 * 2))); do ok=0; for h in $(hosts | tr , ' '); do curl -sf -m 2 -o /dev/null http://\$h:9000/_health && ok=\$((ok+1)); done; [ \$ok = $NODES ] && exit 0; sleep 0.5; done; exit 1"
}
leader() {
  client "for i in \$(seq 50); do n=0; for h in $(hosts | tr , ' '); do n=\$((n+1)); curl -s -m 1 http://\$h:9000/_metrics | grep -q '^objelith_leader 1' && { echo \$n; exit; }; done; sleep 0.2; done; exit 1"
}
follower() { local l; l=$(leader) || return 1; echo $((l % NODES + 1)); }
up() {
  local tar=$1 me n p=(); [ -f "$tar" ] || fail "no $tar"
  [ -f "$STATE/env" ] && fail "$STATE/env exists: run down first"
  me=$(curl -sS -m 10 https://checkip.amazonaws.com) || fail "can't tell this machine's address"
  [[ $me =~ ^[0-9.]+$ ]] || fail "not an IPv4 address: $me"
  for v in RESULTS PROJECT ZONE NODES NODE_TYPE CLIENT_TYPE DISKS DISK_GB MAX_HOURS; do echo "$v=${!v}"; done > "$STATE/env"
  rm -f "$STATE/key" "$STATE/key.pub" "$STATE/known_hosts"; ssh-keygen -q -t ed25519 -N '' -C tester -f "$STATE/key"
  (umask 077; for v in OBJELITH_SECRET_KEY OBJELITH_NODE_SECRET; do echo "$v=$(openssl rand -hex 20)"; done > "$STATE/creds"; echo OBJELITH_ACCESS_KEY=admin >> "$STATE/creds")
  echo "tester:$(cat "$STATE/key.pub")" > "$STATE/ssh-keys"
  say "network"
  gc compute networks create $NAME --subnet-mode=custom --format=none || fail network
  gc compute networks subnets create $NAME --network=$NAME --region="$REGION" --range=10.10.0.0/24 --format=none || fail subnet
  gc compute firewall-rules create $NAME-ssh --network=$NAME --allow=tcp:22 --source-ranges="$me/32" --format=none & p+=($!)
  gc compute firewall-rules create $NAME-internal --network=$NAME --allow=all --source-ranges=10.10.0.0/24 --format=none & p+=($!)
  say "VMs"
  for n in $(seq 0 "$NODES"); do
    local m type=$NODE_TYPE disk=()
    for m in $MOUNTS; do disk+=(--create-disk="name=$NAME-$n-${m#/},device-name=${m#/},size=$DISK_GB,type=pd-ssd,auto-delete=yes"); done
    [ "$n" = 0 ] && { type=$CLIENT_TYPE; disk=(); }
    gc compute instances create "$NAME-$n" --zone="$ZONE" --machine-type="$type" --subnet=$NAME --private-network-ip="$(ip "$n")" \
      --image-family=debian-12 --image-project=debian-cloud --boot-disk-size=20GB --boot-disk-type=pd-standard ${disk[@]+"${disk[@]}"} \
      --no-service-account --no-scopes --metadata-from-file=ssh-keys="$STATE/ssh-keys" --metadata=block-project-ssh-keys=TRUE \
      --max-run-duration="${MAX_HOURS}h" --instance-termination-action=DELETE --format=none & p+=($!)
  done
  for n in "${p[@]}"; do wait "$n" || fail "creating VMs; run down"; done
  gc compute instances list --filter="name~^$NAME-" --format='value(name,networkInterfaces[0].accessConfigs[0].natIP)' | sed "s/^$NAME-//" > "$STATE/addrs"
  say "setup"
  p=(); for n in $(seq 0 "$NODES"); do setup "$n" "$tar" & p+=($!); done
  for n in "${p[@]}"; do wait "$n" || fail "setup"; done
  each "sudo systemctl enable --now objelith" 2>/dev/null
  healthy 60 || fail "the cluster is not healthy"
  say "cluster up; node $(leader) leads"
}
setup() { # node tar
  local i
  for i in $(seq 40); do on "$1" true 2>/dev/null && break; sleep 2; done
  put "$1" "$2" objelith.tar.gz && put "$1" "$STATE/creds" creds || return 1
  on "$1" "chmod 600 creds; for i in 1 2 3 4 5; do sudo apt-get -qq update >/dev/null 2>&1 && sudo DEBIAN_FRONTEND=noninteractive apt-get -qq install -y iperf3 nftables curl jq fio >/dev/null 2>&1 && break; sleep 3; done; command -v iperf3 nft jq >/dev/null || exit 1
    tar -xzf objelith.tar.gz && sudo install */objelith /usr/local/bin/objelith && rm -rf objelith-*/" || return 1
  if [ "$1" = 0 ]; then put 0 "$ROOT/scripts/cloud-load.py" load.py && on 0 "python3 load.py selftest" >/dev/null; return; fi
  on "$1" "sudo modprobe sch_netem || echo 'no netem on node $1'
    for m in $MOUNTS; do sudo mkfs.ext4 -q -F /dev/disk/by-id/google-\${m#/} && sudo mkdir -p \$m && echo \"/dev/disk/by-id/google-\${m#/} \$m ext4 defaults 0 2\" | sudo tee -a /etc/fstab >/dev/null && sudo mount \$m || exit 1; done
    sudo install -m 600 creds /etc/objelith.env && echo 'OBJELITH_LISTEN=0.0.0.0:9000' | sudo tee -a /etc/objelith.env >/dev/null
    printf '[Unit]\nRequiresMountsFor=$MOUNTS\nAfter=network-online.target\nWants=network-online.target\nStartLimitIntervalSec=0\n[Service]\nEnvironmentFile=/etc/objelith.env\nExecStart=/usr/local/bin/objelith $(for n in $(seq "$NODES"); do for m in $DIRS; do printf 'http://%s:9000%s ' "$(ip "$n")" "$m"; done; done)\nRestart=always\nRestartSec=1\nLimitNOFILE=1048576\n[Install]\nWantedBy=multi-user.target\n' | sudo tee /etc/systemd/system/objelith.service >/dev/null
    sudo systemctl daemon-reload; nohup iperf3 -s >/dev/null 2>&1 &"
}

check() {
  local n
  each "/usr/local/bin/objelith --version 2>/dev/null; nproc" | sort | uniq -c
  say "network, Gbit/s"
  for n in $(seq 2 "$NODES"); do echo "node1 -> node$n: $(on 1 "iperf3 -c $(ip "$n") -t 5 -P 4 -J" | tee "$RESULTS/iperf3-node1-node$n.json" | jq -r '.end.sum_received.bits_per_second / 1e9 * 100 | round / 100')"; done
  echo "client -> node1: $(on 0 "iperf3 -c $(ip 1) -t 5 -P 4 -J" | tee "$RESULTS/iperf3-client-node1.json" | jq -r '.end.sum_received.bits_per_second / 1e9 * 100 | round / 100')"
  echo "node1 -> node2 ping: $(on 1 "ping -c 50 -i 0.02 -q $(ip 2) | tail -1")"
  say "fsync of 4 KiB writes on node 1's disk"
  on 1 "sudo fio --name=s --filename=/data/fio --size=64m --bs=4k --rw=write --fdatasync=1 --runtime=5 --time_based --output-format=json; sudo rm -f /data/fio" | tee "$RESULTS/fio-fsync.json" | jq -r '.jobs[0] | "\(.write.iops|round) writes/s, sync p50 \(.sync.lat_ns.percentile."50.000000" / 1e6) ms, p99 \(.sync.lat_ns.percentile."99.000000" / 1e6) ms"'
  say "objelith's own disk test"
  client "OBJELITH_ENDPOINT=http://$(ip 1):9000 /usr/local/bin/objelith admin speedtest" | tee "$RESULTS/speedtest.txt"
  each "hostname; uname -a; lscpu; free -m; df -h" > "$RESULTS/machines.txt"
}

bench() { # [rounds]: throughput with s3anvil (its Linux binary must be on the client as ./s3anvil)
  local ep="http://10.10.0.{11...$((10 + NODES))}:9000" tag n; tag="bench-$(date +%H%M%S)"
  for n in $(seq 0 "$NODES"); do on "$n" "sudo apt-get -qq install -y sysstat >/dev/null 2>&1; nohup sar -o /tmp/$tag.sar -u -d -n DEV -r 2 >/dev/null 2>&1 &"; done
  client "export AWS_ACCESS_KEY_ID=\$OBJELITH_ACCESS_KEY AWS_SECRET_ACCESS_KEY=\$OBJELITH_SECRET_KEY AWS_REGION=us-east-1; mkdir -p $tag
    line() { jq -rc --arg r \$1 --arg s \$2 --arg o \$3 'select(.ops_s) | [\$r, \$s, \$o, (.ops_s|round), (.MiB_s|round), .p50_us/1000, .p95_us/1000, .p99_us/1000, .failed, .phase_start_unix_us] | @csv' | tee -a $tag/summary.csv; }
    echo round,size,op,ops_s,mib_s,p50_ms,p95_ms,p99_ms,failed,start_us | tee $tag/summary.csv
    for r in \$(seq ${1:-3}); do for s in 4096 65536 132096 8388608; do
      c=32; o=2000; [ \$s = 8388608 ] && { c=8; o=200; }
      put=\$(./s3anvil bench put --endpoint '$ep' --managed-buckets 1 --objects \$o --size \$s --concurrency \$c --output $tag/runs --fresh-keys --duration 20 2>>$tag/err.txt); echo \"\$put\" | grep '^{' | line \$r \$s put
      get=\$(./s3anvil bench put --endpoint '$ep' --managed-buckets 1 --objects \$o --size \$s --concurrency \$c --output $tag/runs 2>>$tag/err.txt | head -n 1)
      ./s3anvil bench get \$get --duration 20 --concurrency \$c --key-order random 2>>$tag/err.txt | grep '^{' | line \$r \$s get
      [ \$s = 65536 ] && ./s3anvil bench mixed \$get --mix get=7,put=2,stat=1 --duration 20 --concurrency \$c 2>>$tag/err.txt | grep '^{' | line \$r \$s mixed
      [ \$s = 65536 ] && ./s3anvil bench list-scan \$get --duration 10 --concurrency 8 2>>$tag/err.txt | grep '^{' | line \$r \$s list-scan
      ./s3anvil clean \$(echo \"\$put\" | head -n 1) >>$tag/err.txt 2>&1; ./s3anvil clean \$get >>$tag/err.txt 2>&1
    done; done; tar -czf $tag.tgz $tag; wc -l $tag/err.txt"
  for n in $(seq 0 "$NODES"); do on "$n" "pkill -x sar; pkill -x sadc; sleep 1; LC_ALL=C sadf -d /tmp/$tag.sar -- -u -d -n DEV -r | gzip" > "$RESULTS/$tag.sar.node$n.csv.gz"; done
  fetch "$tag.tgz"
}

peers() { local n; for n in $(seq "$NODES"); do [ "$n" = "$1" ] || ip "$n"; done; }
cut() { # node in|out|both
  local s; s=$(peers "$1" | paste -sd, -)
  on "$1" "sudo nft add table inet oct; sudo nft 'add chain inet oct i { type filter hook input priority 0; }'; sudo nft 'add chain inet oct o { type filter hook output priority 0; }'
    [ $2 = out ] || sudo nft 'add rule inet oct i ip saddr { $s } drop'; [ $2 = in ] || sudo nft 'add rule inet oct o ip daddr { $s } drop'; sudo nft list table inet oct | grep -c drop"
}
netem() { # netem arguments: between nodes only, so that the client sees each node as before
  local n f; for n in $(seq "$NODES"); do
    f=$(for p in $(peers "$n"); do echo "sudo tc filter add dev \$d parent 1: protocol ip u32 match ip dst $p/32 flowid 1:4;"; done)
    on "$n" "d=\$(ip -o route get 10.10.0.1 | sed 's/.* dev \([^ ]*\).*/\1/'); sudo tc qdisc replace dev \$d root handle 1: prio bands 4 && sudo tc qdisc add dev \$d parent 1:4 netem $1 && $f true" || return 1
  done
  say "ping between nodes now: $(on 1 "ping -c 20 -i 0.05 -q $(ip 2) | tail -1")"
}
netem_off() { each "d=\$(ip -o route get 10.10.0.1 | sed 's/.* dev \([^ ]*\).*/\1/'); sudo tc qdisc del dev \$d root"; }

fault() { # name
  local f=$1 tag secs=${SECONDS_LOADED:-60} hit=15 hold=25 x="" pid
  tag="$f-$(date +%H%M%S)"
  healthy 120 || fail "not healthy before $f"
  [ "$f" = crash-all ] && { secs=120; hold=0; }
  case $f in *leader*) x=$(leader);; *follower*) x=$(follower);; esac
  # Latency and loss hold for the whole run: their cost is the result.
  case $f in rtt-1) netem "delay 500us";; rtt-5) netem "delay 2500us";; rtt-20) netem "delay 10ms";; loss-1) netem "loss 1%";; esac || fail "netem"
  say "=== $f${x:+ (node $x)}"; metrics "$tag.before"
  load run --tag "$tag" --seconds "$secs" --rate "${RATE:-300}" > "$RESULTS/$tag.out" & pid=$!
  sleep $hit; say "fault on"
  case $f in
    kill-*) on "$x" "sudo systemctl kill -s KILL objelith; sudo systemctl stop objelith; systemctl is-active objelith";;
    cut-*-in) cut "$x" in;; cut-*-out) cut "$x" out;; cut-*) cut "$x" both;;
    crash-all) each "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; (sleep 1; echo b > /proc/sysrq-trigger) >/dev/null 2>&1 &'";;
  esac
  sleep $hold; [ $hold = 0 ] || say "fault off"
  case $f in
    kill-*) on "$x" "sudo systemctl start objelith";;
    cut-*) on "$x" "sudo nft delete table inet oct";;
  esac
  wait $pid || say "FAIL: the load exited with an error"
  case $f in rtt-* | loss-*) netem_off;; esac
  jq -c '{ok, errors, write_gap_s, write_gap_at, violations, first_violations, PUT, GET}' "$RESULTS/$tag.out"
  healthy 180 || say "FAIL: not healthy after $f"
  [ "$f" = crash-all ] && { say "boot ids: $(each "uptime -s" | sort | paste -sd' ' -)"; each "nohup iperf3 -s >/dev/null 2>&1 &"; }
  load verify --tag "$tag"
  load whole --tag "$tag" --seconds 180; fetch "$tag.json" "$tag.csv.gz"; metrics "$tag.after"
}

upgrade() { # tar [pause]: one node at a time, under load
  local tag n pid; tag="upgrade-$(date +%H%M%S)"
  for n in $(seq "$NODES"); do put "$n" "$1" new.tar.gz & done; wait
  each "mkdir -p new && tar -xzf new.tar.gz -C new && ls new"
  load run --tag "$tag" --seconds $((NODES * (15 + ${2:-5}) + 10)) > "$RESULTS/$tag.out" & pid=$!
  sleep 5
  for n in $(seq "$NODES"); do
    say "node $n"; on "$n" "sudo install new/*/objelith /usr/local/bin/objelith && sudo systemctl restart objelith"
    healthy 60 || fail "node $n is not back"; sleep "${2:-5}"
  done
  wait $pid
  jq -c '{ok, errors, write_gap_s, violations, first_violations, PUT, GET}' "$RESULTS/$tag.out"
  load verify --tag "$tag"; load whole --tag "$tag" --seconds 180; fetch "$tag.json" "$tag.csv.gz"; metrics "$tag.after"
}

wipe() { # GiB: fill, then empty a follower and time its rebuild while load goes on
  local x tag want got t0 big
  tag="wipe-$(date +%H%M%S)"
  load fill --tag "$tag-data" --gib "${1:-20}"; x=$(follower)
  # A shard holds a K-th of its object: count those of fill's 8 MiB objects, not of the load's 3 MB ones.
  big="sudo find $DIRS -path '*/blobs/*' -type f -size +$((5120 / $(on "$x" "curl -s localhost:9000/_metrics" | awk '/^objelith_data_shards/ { print $2 }')))k | wc -l"
  want=$(on "$x" "$big")
  say "=== wiping node $x, which holds $want shard files, $(on "$x" "sudo du -shc $DIRS | tail -1 | cut -f1")"
  on "$x" "sudo systemctl stop objelith; sudo find $MOUNTS -mindepth 1 -maxdepth 1 -name d -exec rm -rf {} +; sudo systemctl start objelith"; t0=$(date +%s)
  load run --tag "$tag" --seconds 120 > "$RESULTS/$tag.out" & local pid=$!
  healthy 180 && say "node $x takes writes after $(($(date +%s) - t0)) s"
  while got=$(on "$x" "$big"); [ "${got:-0}" -lt "$want" ]; do
    [ $(($(date +%s) - t0)) -gt 1800 ] && { say "FAIL: only $got of $want shard files after 30 min"; break; }; sleep 3
  done
  say "node $x has $got shard files $(($(date +%s) - t0)) s after the wipe, $(on "$x" "sudo du -shc $DIRS | tail -1 | cut -f1")"
  wait $pid
  jq -c '{ok, errors, write_gap_s, violations, first_violations, PUT, GET}' "$RESULTS/$tag.out"
  load verify --tag "$tag"; load whole --tag "$tag" --seconds 300; load verify --tag "$tag-data"
  fetch "$tag.json" "$tag.csv.gz"; metrics "$tag.after"
}

soak() { # seconds, in the background on the client
  each "nohup sh -c 'while :; do echo \$(date +%s) \$(ps -o rss= -C objelith) \$(df --total --output=used $MOUNTS | tail -1) \$(curl -s localhost:9000/_metrics | grep -c \"^objelith_leader 1\") \$(cat /proc/loadavg | cut -d\" \" -f1); sleep 30; done' > soak.log 2>&1 &"
  client "nohup python3 load.py run --hosts $(hosts) --tag soak --seconds $1 --rate ${RATE:-150} --keep 1000 > soak.out 2>&1 &"
  say "soak runs for $1 s"
}
soak_end() {
  local n
  client "cat soak.out"; fetch soak.json soak.csv.gz; metrics soak.after
  for n in $(seq "$NODES"); do on "$n" "cat soak.log" > "$RESULTS/soak-node$n.log"; done
  load verify --tag soak; load whole --tag soak --seconds 600; state
}
state() {
  each "echo \"\$(hostname): \$(systemctl show -p NRestarts --value objelith) restarts, \$(sudo journalctl -u objelith -o cat | grep -ciE 'panic|[1-9][0-9]* blobs beyond repair') panics or lost blobs, \$(ps -o rss= -C objelith | awk '{print int(\$1/1024)}') MiB, \$(df -h --total --output=used $MOUNTS | tail -1) used\"" | sort
}

down() {
  local n i; for n in $(seq "$NODES"); do on "$n" "sudo journalctl -u objelith -o short-iso --no-pager" | gzip > "$RESULTS/server-node$n.log.gz"; done
  i=$(gc compute instances list --filter="name~^$NAME-[0-9]+$" --format='value(name)')
  # shellcheck disable=SC2086 # one argument per VM
  [ -z "$i" ] || gc compute instances delete $i --zone="$ZONE" --delete-disks=all
  gc compute firewall-rules delete $NAME-ssh $NAME-internal
  gc compute networks subnets delete $NAME --region="$REGION"
  gc compute networks delete $NAME
  n=$( (gc compute instances list --format='value(name)'; gc compute disks list --format='value(name)'; gc compute addresses list --format='value(name)'; gc compute networks list --format='value(name)'; gc compute firewall-rules list --format='value(name)') 2>/dev/null | grep "^$NAME")
  [ -z "$n" ] || fail "still there: $n"
  rm -f "$STATE/env" "$STATE/creds" "$STATE/key" "$STATE/key.pub" "$STATE/ssh-keys"
  say "all deleted"
}

cmd=${1:-}; [ $# -gt 0 ] && shift
case $cmd in up | check | bench | fault | upgrade | wipe | soak | soak-end | state | down) exec > >(tee -a "$RESULTS/run.log") 2>&1; echo "--- $(date '+%F %T') $cmd $*";; esac
case $cmd in
  up | check | bench | fault | upgrade | wipe | soak | state | down | healthy | leader | on | client) "$cmd" "$@";;
  soak-end) soak_end;;
  *) sed -n '2,16p' "$0"; exit 1;;
esac
