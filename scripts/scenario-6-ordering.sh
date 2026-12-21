#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
base=$(total_messages "$TOPIC")

title "30 successive updates to one person, interleaved with another"
id=$(create_person "Seq 00"); other=$(create_person "Other")
for i in $(seq -w 1 30); do update_person "$id" "Seq $i"; update_person "$other" "Other $i"; done
wait_delivery $((base + 62))

title "Order in which Kafka stored the messages for person $id"
read_seq=$(kafka kafka-console-consumer --topic "$TOPIC" --from-beginning --max-messages "$(total_messages "$TOPIC")" \
  --timeout-ms 20000 --formatter-property print.key=true 2>/dev/null | grep "^$id" | grep -o 'Seq [0-9]*' | awk '{print $2}' | tr '\n' ' ')
echo "$read_seq"
equals "sequence in order and without gaps" "$read_seq" "$(seq -w 0 30 | tr '\n' ' ')"
equals "final state in the consumer" "$(participant "$id")" "SEQ 30 / new@example.com"
