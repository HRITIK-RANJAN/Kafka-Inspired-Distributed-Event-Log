#!/usr/bin/env bash
# Demo 6 - Backpressure: brokers bound the uncommitted tail of each partition
# (-max-uncommitted 2000). One follower is frozen so the high watermark cannot move; fast
# acks=1 producers (which do not wait for it) are told Backpressure and slow down
# instead of growing the log tail without limit. A slow consumer with -max-unacked shows
# the consumer side.
source "$(dirname "$0")/lib.sh"
banner "Demo 6: bounded queues and backpressure"
restart_cluster "-max-uncommitted 2000 -lag-max 8s"
TOPIC="bp-$RUN_ID"; create_topic "$TOPIC" 2
FOLLOWER=$(klctl metadata | grep "$TOPIC" | sed 's/.*leader= *\([0-9]*\).*/\1/' | sort -u | python3 -c 'import sys; l={int(x) for x in sys.stdin}; print(min({1,2,3}-l))')
step "freeze broker$FOLLOWER (it leads nothing: the HW of both partitions gets stuck)"
start_producer p1 "$TOPIC" 0 0 -acks 1 -duration 6s; start_producer p2 "$TOPIC" 0 0 -acks 1 -duration 6s
sleep 1.5; "$ROOT/scripts/cluster.sh" pause "broker$FOLLOWER"
sleep 3; echo "while frozen (uncommitted = LEO - HW stays near the limit):"
for B in 1 2 3; do [ "$B" != "$FOLLOWER" ] && klctl status "127.0.0.1:$((7910 + B))" | grep "$TOPIC"; done
"$ROOT/scripts/cluster.sh" resume "broker$FOLLOWER"
wait_producers
step "producer summaries: backpressure_events > 0, failed = 0"; producer_summary
step "broker counters"
for B in 1 2 3; do echo -n "broker$B backpressure_rejections: "; klctl metrics "127.0.0.1:$((7910 + B))" | grep -o '"backpressure_rejections": [0-9]*' || echo 0; done
step "slow consumer: 300us per record, commits every 2s; with and without -max-unacked 500"
for CAP in 0 500; do
  start_consumer "c$CAP" "g$CAP-$RUN_ID" "$TOPIC" -process-delay 300us -commit-interval 2s -max-unacked $CAP
  sleep 4; stop_proc "c$CAP"; grep -h "max delivered" "$DEMO_DIR/c$CAP.log" | tail -1
done
restart_cluster
echo "(restored a default cluster)"
