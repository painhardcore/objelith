#!/usr/bin/env bash
# One look at a running soak: cheap enough for every 30 minutes.  soak/check.sh [errors]
# "errors" also reads the request log on the client, which costs it CPU: at most once every 2 hours.
cd "$(dirname "$0")/.." || exit 1; T=scripts/cloud-test.sh
date '+%F %T'; $T state
$T client 'pgrep -f "[l]oad.py run" >/dev/null && echo "load: running" || echo "load: NOT running"; cat soak.out; df -h --output=avail / | tail -1; uptime'
for n in 1 2 3; do
  echo "== node $n: time, RSS KiB, disk used KiB, leads, load average (first, hour ago, now)"
  $T on "$n" 'head -1 soak.log; tail -120 soak.log | head -1; tail -1 soak.log
    sudo ls -l /data/d/raft | grep log; sudo du -sh /data/d/segments /data/d/blobs | tr "\n" " "; echo
    curl -s -m 5 localhost:9000/_metrics | grep -E "^objelith_(blobs_beyond_repair_total|shards_rebuilt_total|disk_online|uptime_seconds)|^objelith_requests_total.*code=\"[345]"
    sudo journalctl -k --no-pager | grep -iE "out of memory|oom-kill|i/o error" | tail -3
    sudo journalctl -u objelith --since "-35min" -o short-iso --no-pager | tail -5 | cut -c1-250'
done
[ "${1:-}" = errors ] && $T client 'nice zcat soak.csv.gz 2>/dev/null | awk -F, "NR > 1 { n++; if (\$6 == 0) { bad++; if (bad <= 20) print } } END { print n+0, \"requests logged,\", bad+0, \"failed\" }"'
exit 0
