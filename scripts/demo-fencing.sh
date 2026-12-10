#!/usr/bin/env bash
# Demo 4 - Fencing: freeze a consumer (SIGSTOP) past the session timeout. A new
# generation gives its partitions to someone else. When it wakes (SIGCONT) its
# commit carries the old generation and is rejected: fenced_commits counts it.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="fence-$RUN_ID"; GROUP="fence-group-$RUN_ID"
fenced() { local n=0 a; for a in 127.0.0.1:7901 127.0.0.1:7902 127.0.0.1:7903; do
  n=$((n + $(curl -s "http://$a/metrics" | python3 -c 'import sys,json; print(json.load(sys.stdin)["counters"].get("fenced_commits",0))'))); done; echo $n; }
banner "Demo 4: fencing a zombie consumer"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 50000 2500
start_consumer c1 "$GROUP" "$TOPIC"
start_consumer c2 "$GROUP" "$TOPIC" -commit-interval 300ms
sleep 4; show_group "$GROUP"

# On waking, c2 has two timers pending (heartbeat, commit) and handles one first. If it is the
# heartbeat, c2 learns it was removed and rejoins before it commits anything; if it is the
# commit, the old generation is refused. Both are safe, so the freeze is repeated (up to 5
# times) until a refused commit is seen.
for attempt in 1 2 3 4 5; do
  step "attempt $attempt: SIGSTOP c2 (a long GC pause / frozen VM) for 3 s, longer than the 1.5 s session timeout"
  pause_proc c2; sleep 3
  show_group "$GROUP" | head -2; echo "(c2 expired; c1 owns everything under a new generation)"
  BEFORE=$(fenced)
  resume_proc c2; sleep 1.5
  echo "fenced commits: $BEFORE -> $(fenced)"
  grep -h "generation" "$DEMO_DIR/c2.log" | tail -2
  [ "$(fenced)" -gt "$BEFORE" ] && { echo "c2's commit carried its old generation and was refused: it never overwrote the new owner's offsets"; break; }
  echo "(c2 noticed it was removed before committing: also safe. Trying again.)"
done
step "c2 is back as a member of the current generation"; show_group "$GROUP"

wait_producers; wait_lag_zero "$GROUP"; stop_all_consumers
step "verifier"; verify_run "$TOPIC" "$GROUP"
