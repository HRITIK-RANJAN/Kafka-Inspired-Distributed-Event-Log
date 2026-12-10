#!/usr/bin/env bash
# Local cluster of real processes: 3 ownership-service nodes (Raft) + 3 brokers.
#
#   scripts/cluster.sh start            # build first: make build
#   scripts/cluster.sh status
#   scripts/cluster.sh kill broker2     # SIGKILL (crash)       names: meta1..3, broker1..3
#   scripts/cluster.sh pause broker2    # SIGSTOP (freeze)
#   scripts/cluster.sh resume broker2   # SIGCONT
#   scripts/cluster.sh restart broker2
#   scripts/cluster.sh stop             # SIGTERM everything, keep data
#   scripts/cluster.sh clean            # stop and delete run/ (data, logs, pids)
#
# Data: run/data/<name>, logs: run/logs/<name>.log (JSON), pids: run/pids/.
# Extra broker flags: BROKER_ARGS="-max-uncommitted 2000" scripts/cluster.sh start
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

start_node() {
  local name=$1 kind=${1%[0-9]} n=${1##*[a-z]} extra=()
  [ "$kind" = broker ] && read -ra extra <<< "${BROKER_ARGS:-}"
  local bin=$BIN/$kind; [ "$kind" = meta ] && bin=$BIN/metad
  [ -x "$bin" ] || { echo "$bin missing: run make build" >&2; exit 1; }
  local cfg=$ROOT/configs/$([ "$kind" = meta ] && echo metad || echo broker)-$n.json
  # The process must not inherit this script's stdout/stderr/stdin, or a caller that
  # pipes the script's output (| tail) would wait for the broker to exit.
  cd "$ROOT" || exit 1
  nohup "$bin" -config "$cfg" -data "$RUN/data/$name" ${extra[@]+"${extra[@]}"} \
      >> "$RUN/logs/$name.log" 2>&1 < /dev/null &
  echo $! > "$RUN/pids/$name.pid"
}

case "${1:-}" in
  start)
    for n in meta1 meta2 meta3 broker1 broker2 broker3; do start_node $n; done
    for _ in $(seq 1 60); do
      if klctl metadata 2>/dev/null | grep -q 'brokers map\[1:.*2:.*3:'; then break; fi
      sleep 0.25
    done
    klctl meta-status; klctl metadata ;;
  stop)
    for f in "$RUN"/pids/meta*.pid "$RUN"/pids/broker*.pid; do
      [ -e "$f" ] && { kill -CONT "$(cat "$f")" 2>/dev/null; kill -TERM "$(cat "$f")" 2>/dev/null; rm -f "$f"; }
    done
    echo stopped ;;
  clean) "$0" stop; rm -rf "$RUN"; echo "removed $RUN" ;;
  status) klctl meta-status; klctl metadata ;;
  kill)    kill -9 "$(pid_of "$2")" && echo "killed $2" ;;
  pause)   pause_proc "$2" && echo "paused $2" ;;
  resume)  resume_proc "$2" && echo "resumed $2" ;;
  restart) kill -9 "$(pid_of "$2")" 2>/dev/null; sleep 0.3; start_node "$2"; echo "restarted $2" ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
