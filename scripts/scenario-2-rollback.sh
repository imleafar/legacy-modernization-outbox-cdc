#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
doc=$(new_document)
outbox_before=$(sql person_db "select n_tup_ins from pg_stat_user_tables where relname='outbox'")
topic_before=$(total_messages "$TOPIC")
written() { sql person_db "select (select count(*) from person where document='$doc') + (select count(*) from outbox where payload->'data'->>'document'='$doc')"; }

title "POST with simulateFailure=true (writes person and outbox, then fails before commit)"
http "$API/people?simulateFailure=true" -d "{\"document\":\"$doc\",\"name\":\"Never existed\"}"; echo
equals "rows in person + outbox for the document" "$(written)" "0"

title "The INSERT into the outbox did run and was rolled back"
# n_tup_ins also counts inserts undone by a rollback.
inserted() { [ "$(sql person_db "select n_tup_ins from pg_stat_user_tables where relname='outbox'")" -gt "$outbox_before" ]; }
wait_for 20 "PostgreSQL statistics record the rolled-back INSERT" inserted

title "Control: a normal registration right after"
# If the rolled-back event had leaked, the topic would grow by 2, not 1.
create_person "Control" >/dev/null
wait_delivery $((topic_before + 1))
equals "new messages in the topic" "$(($(total_messages "$TOPIC") - topic_before))" "1"
