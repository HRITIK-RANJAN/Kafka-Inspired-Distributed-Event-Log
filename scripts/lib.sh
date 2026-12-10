#!/usr/bin/env bash
# Shared helpers for the demo scripts. Source it: source "$(dirname "$0")/lib.sh"
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin"
RUN="${RUN_DIR:-$ROOT/run}"
META="127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903"
RUN_ID="$(date +%H%M%S)"
DEMO_DIR="$RUN/demo-$RUN_ID"
mkdir -p "$RUN/pids" "$RUN/logs" "$DEMO_DIR"

klctl() { "$BIN/klctl" -meta "$META" "$@"; }

banner() { printf '\n\033[1m=== %s\033[0m\n' "$*"; }
step()   { printf '\n\033[36m--> %s\033[0m\n' "$*"; }

require_cluster() {
  if ! klctl meta-status 2>/dev/null | grep -q leader; then
    echo "No cluster running. Start one first: scripts/cluster.sh start" >&2
    exit 1
  fi
}

create_topic() { klctl create "$1" "$2" 3 >/dev/null && sleep 1.5; }

# start_producer NAME TOPIC COUNT RATE [extra producer flags]
start_producer() {
  local name=$1 topic=$2 count=$3 rate=$4; shift 4
  "$BIN/producer" -meta "$META" -name "$name" -topic "$topic" -count "$count" -rate "$rate" \
    -out "$DEMO_DIR/$name.acked.jsonl" "$@" > "$DEMO_DIR/$name.summary.json" 2> "$DEMO_DIR/$name.err" &
  echo $! > "$RUN/pids/$name.pid"
  PRODUCERS="${PRODUCERS:-} $name"
}

# start_consumer NAME GROUP TOPIC [extra consumer flags]
start_consumer() {
  local name=$1 group=$2 topic=$3; shift 3
  "$BIN/consumer" -meta "$META" -group "$group" -topic "$topic" -id "$name" -sink "$DEMO_DIR/$name.sink" "$@" \
    >> "$DEMO_DIR/$name.log" 2>&1 &
  echo $! > "$RUN/pids/$name.pid"
}

pid_of()        { cat "$RUN/pids/$1.pid"; }
kill_proc()     { kill -9 "$(pid_of "$1")" 2>/dev/null || true; }
pause_proc()    { kill -STOP "$(pid_of "$1")"; }
resume_proc()   { kill -CONT "$(pid_of "$1")"; }
stop_proc()     { kill -TERM "$(pid_of "$1")" 2>/dev/null || true; wait "$(pid_of "$1")" 2>/dev/null || true; }
wait_proc()     { wait "$(pid_of "$1")" 2>/dev/null || true; }

stop_all_consumers() {
  for f in "$RUN"/pids/c*.pid; do
    [ -e "$f" ] || continue
    kill -TERM "$(cat "$f")" 2>/dev/null || true
  done
  sleep 1
}

# wait_lag_zero GROUP [timeout seconds]
wait_lag_zero() {
  local group=$1 timeout=${2:-60} i
  for ((i = 0; i < timeout * 4; i++)); do
    if klctl lag "$group" 2>/dev/null | grep -q '^total lag 0$'; then return 0; fi
    sleep 0.25
  done
  echo "(lag did not reach 0 within ${timeout}s)"
  return 1
}

show_group() { klctl group "$1"; }

# verify TOPIC [GROUP] [extra verifier flags]: print the verifier report; non-zero exit on failure.
verify_run() {
  local topic=$1 group=${2:-}; shift; shift || true
  local args=(-meta "$META" -topic "$topic" -acked "${ACKED_GLOB:-$DEMO_DIR/*.acked.jsonl}")
  [ -n "$group" ] && args+=(-group "$group" -sinks "$DEMO_DIR/*.sink")
  "$BIN/verifier" "${args[@]}" "$@" | tee "$DEMO_DIR/verify-$topic.json"
}

producer_summary() { for p in ${PRODUCERS:-}; do echo "$p: $(cat "$DEMO_DIR/$p.summary.json")"; done; }
wait_producers()   { for p in ${PRODUCERS:-}; do wait_proc "$p"; done; }

# restart_cluster [BROKER_ARGS]: wipe the cluster and start a fresh one (optionally with extra
# broker flags). The demo directory is recreated because "cluster.sh clean" removes run/.
restart_cluster() {
  BROKER_ARGS="${1:-}" "$ROOT/scripts/cluster.sh" clean >/dev/null
  mkdir -p "$RUN/pids" "$RUN/logs" "$DEMO_DIR"
  BROKER_ARGS="${1:-}" "$ROOT/scripts/cluster.sh" start >/dev/null
}
