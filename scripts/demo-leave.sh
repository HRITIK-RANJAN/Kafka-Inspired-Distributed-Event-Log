#!/usr/bin/env bash
# Demo 2 - Graceful leave: SIGTERM a consumer. It commits, sends LeaveGroup, and
# its partitions are reassigned within one round trip (no timeout involved).
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="leave-$RUN_ID"; GROUP="leave-group-$RUN_ID"
banner "Demo 2: graceful leave"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 60000 3000
for c in c1 c2 c3; do start_consumer $c "$GROUP" "$TOPIC"; done
sleep 4; show_group "$GROUP"

step "SIGTERM c3 (graceful: commit + LeaveGroup)"
T0=$(python3 -c 'import time; print(time.time())')
kill -TERM "$(pid_of c3)"
until [ "$(klctl group "$GROUP" | head -1 | sed 's/.*members \[\(.*\)\]/\1/' | wc -w)" -le 2 ]; do sleep 0.02; done
T1=$(python3 -c 'import time; print(time.time())')
python3 -c "print('partitions reassigned %.0f ms after SIGTERM' % (($T1 - $T0) * 1000))"
show_group "$GROUP"

wait_producers; wait_lag_zero "$GROUP"; stop_all_consumers
step "verifier"; verify_run "$TOPIC" "$GROUP"
