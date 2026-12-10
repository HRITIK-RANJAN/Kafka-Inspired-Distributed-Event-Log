#!/usr/bin/env bash
# Demo 5 - Duplicate delivery: a consumer crashes AFTER processing records but
# BEFORE committing them (-crash-after). Its successor re-processes them: the
# verifier shows redelivered > 0 and skipped = 0 (at-least-once, nothing skipped).
source "$(dirname "$0")/lib.sh"; require_cluster
TOPIC="dup-$RUN_ID"; GROUP="dup-group-$RUN_ID"
banner "Demo 5: crash between processing and commit"
create_topic "$TOPIC" 4
start_producer p1 "$TOPIC" 40000 4000
step "c1 will exit abruptly after processing 3000 records, without committing them"
start_consumer c1 "$GROUP" "$TOPIC" -crash-after 3000 -commit-interval 5s
wait_proc c1; echo "c1 exited"; klctl lag "$GROUP"
step "c2 takes over from the last committed offsets"
start_consumer c2 "$GROUP" "$TOPIC"
wait_producers; wait_lag_zero "$GROUP"; stop_all_consumers
step "verifier"; verify_run "$TOPIC" "$GROUP"
echo; echo 'Look at consumption.redelivered (the duplicates) and consumption.skipped (must be 0).'
