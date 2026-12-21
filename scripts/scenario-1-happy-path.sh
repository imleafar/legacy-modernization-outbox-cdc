#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
start=$(now); base=$(total_messages "$TOPIC")

title "Register"
id=$(create_person "  João da Conceição")
wait_delivery $((base + 1))
equals "participant created in registry_db" "$(participant "$id")" "JOAO DA CONCEICAO / test@example.com | 11 99999-0000"

title "Update"
update_person "$id" "João Updated"
wait_delivery $((base + 2))
equals "participant updated" "$(participant "$id")" "JOAO UPDATED / new@example.com"

title "Remove"
remove_person "$id"
wait_delivery $((base + 3))
equals "participant removed" "$(participant "$id")" ""

title "Consumer log"
consumer_logs "$start"
echo "See the messages: http://localhost:8080/ui/clusters/outbox-poc/all-topics/$TOPIC/messages (key $id)"
