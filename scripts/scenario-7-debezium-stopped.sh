#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
base=$(total_messages "$TOPIC"); before=$(processed)

title "Stop Kafka Connect"
docker compose stop connect 2>/dev/null

title "Generate 10 events: the API keeps responding, because it does not depend on Kafka"
scripts/generate-load.sh 5
sleep 3
equals "new messages in the topic" "$(($(total_messages "$TOPIC") - base))" "0"
echo "Slot (active | WAL retained): $(sql postgres "select active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) from pg_replication_slots where slot_name='outbox_slot'")"

title "Delete the entire outbox before Debezium comes back"
sql person_db "delete from outbox"
equals "rows in the outbox" "$(sql person_db 'select count(*) from outbox')" "0"

title "Start Connect: it resumes from the WAL, not from the table"
docker compose up -d --wait connect 2>/dev/null
wait_delivery $((base + 10))
equals "events processed by the consumer" "$(($(processed) - before))" "10"
