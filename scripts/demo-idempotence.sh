#!/usr/bin/env bash
# Idempotent producer: 20% of produce acknowledgements are lost (klctl loseacks), so
# producers resend batches that are already stored. Without producer ids the log gets
# duplicates; with them (the default) it gets none.
source "$(dirname "$0")/lib.sh"; require_cluster
banner "Idempotent producer under lost acknowledgements"
for B in 1 2 3; do klctl loseacks "127.0.0.1:$((7910 + B))" 20 >/dev/null; done
for MODE in false true; do
  TOPIC="idem-$MODE-$RUN_ID"; create_topic "$TOPIC" 3
  step "producer -idempotent=$MODE"
  PRODUCERS=""; start_producer "p-$MODE" "$TOPIC" 20000 0 -idempotent=$MODE
  wait_producers; producer_summary
  ACKED_GLOB="$DEMO_DIR/p-$MODE.acked.jsonl" verify_run "$TOPIC" "" -allow-duplicates | grep -E '"(records|acked|lostAcked|duplicates)"'
done
for B in 1 2 3; do klctl heal "127.0.0.1:$((7910 + B))" >/dev/null; done
echo; echo "Without ids: duplicates > 0. With ids: duplicates = 0 and 'duplicates_suppressed' counts the resends the leader recognised."
