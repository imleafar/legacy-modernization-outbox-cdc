#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
base=$(total_messages "$TOPIC"); before=$(processed)

title "Kill the consumer (kill, no graceful shutdown)"
docker compose kill registry-consumer

title "Generate 20 events while it is down"
scripts/generate-load.sh 10
wait_for 60 "Debezium published everything even without a consumer" topic_has $((base + 20))
equals "events processed while down" "$(($(processed) - before))" "0"

title "Bring it back up"
docker compose up -d --wait registry-consumer 2>/dev/null
# After a kill, the group only releases the partitions when the old session expires (about 45s).
wait_for 120 "consumer caught up (lag 0)" no_lag
equals "events processed after coming back" "$(($(processed) - before))" "20"
