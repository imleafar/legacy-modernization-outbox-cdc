#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
start=$(now); dlt_before=$(total_messages "$TOPIC.DLT")
person=$(uuidgen | tr 'A-Z' 'a-z')

# console-producer format: headers <TAB> key <TAB> value
publish() {
  printf 'id:%s,type:PersonRegistered\t%s\t%s\n' "$(uuidgen | tr 'A-Z' 'a-z')" "$person" "$1" |
    kafka kafka-console-producer --topic "$TOPIC" --reader-property parse.headers=true --reader-property parse.key=true
}

title "Publish 2 invalid messages and 1 valid one, all with the same key (same partition)"
publish '{this is not json'
publish '{"version":99,"data":{}}'
publish "{\"version\":2,\"data\":{\"personId\":\"$person\",\"document\":\"1\",\"fullName\":\"After the error\",\"contacts\":[{\"type\":\"EMAIL\",\"value\":\"v2@x.com\"}]}}"
wait_for 60 "consumer caught up (lag 0)" no_lag

equals "new messages in the DLT" "$(($(total_messages "$TOPIC.DLT") - dlt_before))" "2"
equals "the valid one (v2 contract) went through the same partition" "$(participant "$person")" "AFTER THE ERROR / v2@x.com"

title "Consumer log"
consumer_logs "$start"
echo "The reason is in the kafka_dlt-* headers: http://localhost:8080/ui/clusters/outbox-poc/all-topics/$TOPIC.DLT/messages"
