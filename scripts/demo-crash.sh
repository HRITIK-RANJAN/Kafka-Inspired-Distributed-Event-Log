#!/usr/bin/env bash
# Demo 3 - Consumer crash: kill -9 a consumer. After the session timeout (1.5 s)
# the ownership service removes it, a new generation assigns its partitions to the
# survivors, and they resume from the last committed offsets.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="crash-$RUN_ID"; GROUP="crash-group-$RUN_ID"
banner "Demo 3: consumer crash"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 60000 3000
for c in c1 c2 c3; do start_consumer $c "$GROUP" "$TOPIC"; done
sleep 4; show_group "$GROUP"
step "committed offsets just before the crash"; klctl lag "$GROUP"

step "kill -9 c2"
kill_proc c2
sleep 0.3; echo "(session timeout is 1.5 s: c2 is still listed)"; klctl group "$GROUP" | head -2
sleep 2; echo "(after the timeout)"; show_group "$GROUP"
step "the survivors resume from the committed offsets"; sleep 2; klctl lag "$GROUP"

wait_producers; wait_lag_zero "$GROUP"; stop_all_consumers
step "verifier (re-delivered = work c2 had done but not committed)"; verify_run "$TOPIC" "$GROUP"
