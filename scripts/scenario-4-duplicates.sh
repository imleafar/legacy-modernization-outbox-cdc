#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
# Includes updated_at: any rewrite, even with the same values, changes the signature.
signature() { sql registry_db "select count(*) || ':' || coalesce(md5(string_agg(p::text, ',' order by id)), '') from participant p"; }

scripts/generate-load.sh 3
sleep 3
wait_for 60 "consumer caught up (lag 0)" no_lag
snapshot=$(signature); events=$(processed)

title "Stop the consumer and rewind the offset to the beginning"
docker compose stop registry-consumer 2>/dev/null
empty() { kafka kafka-consumer-groups --describe --state --group registry-consumer | grep -q Empty; }
wait_for 90 "group has no active members" empty
kafka kafka-consumer-groups --group registry-consumer --topic "$TOPIC" --reset-offsets --to-earliest --execute

title "Start it: the whole topic is redelivered"
start=$(now)
docker compose up -d --wait registry-consumer 2>/dev/null
wait_for 120 "consumer caught up (lag 0)" no_lag

duplicates=$(consumer_logs "$start" | grep -c DUPLICATE || true)
echo "Messages in topic: $(total_messages "$TOPIC") | ignored as duplicates: $duplicates"
[ "$duplicates" -gt 0 ] || fail "no duplicates: the redelivery did not happen"
equals "participant table untouched" "$(signature)" "$snapshot"
equals "processed_events untouched" "$(processed)" "$events"
