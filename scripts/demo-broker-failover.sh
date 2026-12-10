#!/usr/bin/env bash
# Demo 7 - Broker failure: kill -9 the broker that leads partition 0 while
# producers run. The ownership service elects an in-sync follower with a higher
# epoch; no acknowledged record is lost and (idempotent producers) none is stored twice.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="bfail-$RUN_ID"
banner "Demo 7: partition leader crash"
create_topic "$TOPIC" 6
klctl metadata | grep "$TOPIC"
LEADER=$(klctl metadata | awk -v t="$TOPIC-0" '$1==t' | sed 's/.*leader= *\([0-9]*\).*/\1/')
start_producer p1 "$TOPIC" 100000 4000; start_producer p2 "$TOPIC" 100000 4000
sleep 3
step "kill -9 broker$LEADER (leader of $TOPIC-0)"
"$ROOT/scripts/cluster.sh" kill "broker$LEADER"
sleep 3; klctl metadata | grep "$TOPIC"; echo "(new leaders, higher epochs, ISR shrunk)"
step "restart broker$LEADER: it truncates to the leader's epoch and catches up"
"$ROOT/scripts/cluster.sh" restart "broker$LEADER"
wait_producers; sleep 3; klctl metadata | grep "$TOPIC"
step "producer summaries"; producer_summary
step "verifier"; verify_run "$TOPIC"
