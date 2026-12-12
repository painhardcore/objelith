#!/usr/bin/env bash
# Runs the storage fuzz tests (the segment log, O_DIRECT shard writes, damaged shard files,
# compressed frames, crash recovery) on many cases from a fresh seed. A failing case prints the seed that
# replays it.
#   scripts/fuzz.sh [CASES] [SEED]
set -euo pipefail
cd "$(dirname "$0")/.."
CASES=${1:-2000}
SEED=${2:-$(od -An -N4 -tu4 /dev/urandom | tr -d ' ')}
echo "fuzz: $CASES cases a test from seed $SEED"
OBJELITH_FUZZ_CASES=$CASES OBJELITH_FUZZ_SEED=$SEED cargo test --release fuzz_
