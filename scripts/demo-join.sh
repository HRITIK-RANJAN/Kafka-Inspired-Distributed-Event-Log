#!/usr/bin/env bash
# Demo 1 - Join: consumers 1, 2, 3 join a group while records keep arriving;
# the 6 partitions go 6 -> 3/3 -> 2/2/2. The group uses the sticky assignor, so
# each join moves only the partitions the newcomer needs.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="join-$RUN_ID"; GROUP="join-group-$RUN_ID"
banner "Demo 1: consumers join a group"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 60000 3000

step "c1 joins: it owns all 6 partitions"
start_consumer c1 "$GROUP" "$TOPIC" -assignor sticky; sleep 3; show_group "$GROUP"
step "c2 joins: 3 + 3"
start_consumer c2 "$GROUP" "$TOPIC"; sleep 3; show_group "$GROUP"
step "c3 joins: 2 + 2 + 2 (sticky: each existing member gives up only what the newcomer needs)"
start_consumer c3 "$GROUP" "$TOPIC"; sleep 3; show_group "$GROUP"

wait_producers; wait_lag_zero "$GROUP"; stop_all_consumers
step "producer summary"; producer_summary
step "verifier"; verify_run "$TOPIC" "$GROUP"
