#!/usr/bin/env bash
# Extra: transient failure. Good messages wait for the database to come back instead of going to the DLT.
source "$(dirname "$0")/common.sh"
start=$(now); base=$(total_messages "$TOPIC"); dlt=$(total_messages "$TOPIC.DLT"); before=$(processed)
restore() { sql postgres "alter role registry_user login"; }
on_exit() { restore; }

title "Cut the consumer's access to registry_db"
sql postgres "alter role registry_user nologin"
sql postgres "select count(pg_terminate_backend(pid)) || ' connections terminated' from pg_stat_activity where usename='registry_user'"
scripts/generate-load.sh 5
wait_for 60 "messages in the topic" topic_has $((base + 10))
echo "Waiting 40s: longer than the 3 attempts of the bounded retry would take..."
sleep 40
equals "new messages in the DLT" "$(($(total_messages "$TOPIC.DLT") - dlt))" "0"

title "Restore access"
restore
wait_for 120 "consumer caught up (lag 0)" no_lag
equals "events processed" "$(($(processed) - before))" "10"
equals "new messages in the DLT" "$(($(total_messages "$TOPIC.DLT") - dlt))" "0"

title "Retries in the log"
consumer_logs "$start" | grep FAILED | cut -c1-160
