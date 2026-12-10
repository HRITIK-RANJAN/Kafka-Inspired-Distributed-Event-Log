#!/usr/bin/env bash
# Producer throughput: acks=all/1 x 1/4 producers x idempotent on/off, 3 runs each.
# Writes experiments/throughput.csv, throughput_summary.csv and throughput.png.
source "$(dirname "$0")/lib.sh"
[ -x "$BIN/bench" ] || (cd "$ROOT" && go build -o bin/ ./cmd/...)
"$BIN/bench" -only throughput -repeat "${REPEAT:-3}" -out "$ROOT/experiments"
python3 "$ROOT/scripts/plot.py" || echo "(graphs need matplotlib: pip install matplotlib)"
