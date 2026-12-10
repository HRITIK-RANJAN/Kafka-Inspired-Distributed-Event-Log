#!/usr/bin/env bash
# Rebalance time and backlog drain rate across consumer counts and membership
# changes (join, leave, crash, pause), plus failover time. Writes experiments/*.csv
# and the graphs. It starts its own cluster on ports 8300+: stop cluster.sh first only if
# you also want a quiet machine.
#   scripts/run-experiments.sh                                   # full run, 3 repeats (about 15 min)
#   CONSUMERS=3 FAILURES=crash,leave REPEAT=1 scripts/run-experiments.sh   # quick run
source "$(dirname "$0")/lib.sh"
[ -x "$BIN/bench" ] || (cd "$ROOT" && go build -o bin/ ./cmd/...)
"$BIN/bench" -only "${ONLY:-rebalance,failover}" -repeat "${REPEAT:-3}" \
  -consumers "${CONSUMERS:-2,3,4,6}" -failures "${FAILURES:-join,leave,crash,pause}" -out "$ROOT/experiments"
python3 "$ROOT/scripts/plot.py" || echo "(graphs need matplotlib: pip install matplotlib)"
