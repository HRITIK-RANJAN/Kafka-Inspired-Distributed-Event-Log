#!/usr/bin/env bash
# Demo 8 - Ownership-service failover: kill -9 the Raft leader of the ownership
# service while producers run. A new leader is elected in ~200 ms; brokers keep
# their leases, so producers never notice.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="mfail-$RUN_ID"
banner "Demo 8: ownership-service (Raft) leader crash"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 60000 3000
sleep 3; klctl meta-status
LEADER=$(klctl meta-status | awk '$4=="leader" {print $3}')
step "kill -9 meta$LEADER"
"$ROOT/scripts/cluster.sh" kill "meta$LEADER"
sleep 1; klctl meta-status
wait_producers
step "restart meta$LEADER: it rejoins as a follower and catches up"
"$ROOT/scripts/cluster.sh" restart "meta$LEADER"; sleep 3; klctl meta-status
step "producer summary (failed must be 0)"; producer_summary
step "verifier"; verify_run "$TOPIC"
