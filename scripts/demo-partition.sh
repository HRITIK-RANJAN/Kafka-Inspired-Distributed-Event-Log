#!/usr/bin/env bash
# Network partition (software isolation): the broker leading partition 0 keeps
# running but is cut off. Its lease expires, it stops serving, and the ownership
# service replaces it. After healing it rejoins as a follower.
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="part-$RUN_ID"
banner "Network partition: isolate a leader broker"
create_topic "$TOPIC" 6
LEADER=$(klctl metadata | awk -v t="$TOPIC-0" '$1==t' | sed 's/.*leader= *\([0-9]*\).*/\1/')
ADDR="127.0.0.1:$((7910 + LEADER))"
start_producer p1 "$TOPIC" 60000 3000
sleep 2
step "klctl isolate $ADDR (broker$LEADER keeps running but cannot talk)"
klctl isolate "$ADDR"; sleep 2.5
klctl metadata | grep "$TOPIC"
echo "isolated broker's own view:"; klctl metrics "$ADDR" | grep -E '"leaseValid"'
step "klctl heal $ADDR"; klctl heal "$ADDR"; sleep 3
klctl status "$ADDR" | grep "$TOPIC"
wait_producers
step "producer summary"; producer_summary
step "verifier"; verify_run "$TOPIC"
