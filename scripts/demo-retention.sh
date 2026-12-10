#!/usr/bin/env bash
# Segments and retention: small segments (64 KB) and a 400 KB size limit per partition.
# The oldest segments are deleted as records arrive; a consumer that starts later is
# moved to the earliest retained record.
source "$(dirname "$0")/lib.sh"
banner "Segments, retention, and a late consumer"
restart_cluster "-segment-bytes 65536 -retention-bytes 400000 -maintenance 200ms"
TOPIC="ret-$RUN_ID"; GROUP="late-$RUN_ID"; create_topic "$TOPIC" 2
start_producer p1 "$TOPIC" 300000 0; wait_producers; producer_summary
sleep 2
step "replicas after retention: log start > 0, a handful of segments, bytes bounded"
for B in 1 2 3; do klctl status "127.0.0.1:$((7910 + B))" | grep "$TOPIC"; done
ls -l "$RUN/data/broker1/$TOPIC-0" | head -12
step "a consumer starting now begins at the log start"
start_consumer c1 "$GROUP" "$TOPIC"; sleep 4; klctl lag "$GROUP"
head -2 "$DEMO_DIR/c1.sink"; stop_all_consumers
restart_cluster
echo "(restored a default cluster)"
