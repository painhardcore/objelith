#!/usr/bin/env bash
# Fuzzes the storage code (the segment log, O_DIRECT shard writes, damaged shard files,
# compressed frames, crash recovery, encryption), the parsers of client and stored data, and
# what objelith sends to and reads from SFTP clients and Kafka brokers.
#   scripts/fuzz.sh [CASES] [SEED]
#     Seeded random cases under cargo test, from a fresh seed. A failing case prints the seed
#     that replays it.
#   scripts/fuzz.sh deep [SECONDS] [TARGET...]
#     Coverage-guided, with cargo fuzz on the nightly toolchain: each target of fuzz/ (all by
#     default) for SECONDS (default 300), from fuzz/seeds/<target>. Crashing inputs land in
#     fuzz/artifacts/<target>/.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = deep ]; then
  SECONDS_EACH=${2:-300}
  shift $(($# < 2 ? $# : 2))
  cd fuzz
  TARGETS=("$@")
  [ ${#TARGETS[@]} -gt 0 ] || mapfile -t TARGETS < <(cargo +nightly fuzz list)
  for t in "${TARGETS[@]}"; do
    mkdir -p "corpus/$t" "seeds/$t"
    echo "fuzz: $t for $SECONDS_EACH s"
    # No sanitizer and 16 codegen units: the default build (ASan, one unit) needs more than 7 GB.
    cargo +nightly fuzz run -s none --codegen-units 16 "$t" "corpus/$t" "seeds/$t" -- -max_total_time="$SECONDS_EACH" -timeout=10 -rss_limit_mb=1500
  done
  exit
fi
CASES=${1:-2000}
SEED=${2:-$(od -An -N4 -tu4 /dev/urandom | tr -d ' ')}
echo "fuzz: $CASES cases a test from seed $SEED"
OBJELITH_FUZZ_CASES=$CASES OBJELITH_FUZZ_SEED=$SEED cargo test --release fuzz_
