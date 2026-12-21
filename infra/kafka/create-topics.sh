#!/bin/bash
set -euo pipefail

create() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}

# 3 partitions: ordering is guaranteed per key (person), not across the whole topic.
create outbox.event.Person 3
# The DLT has the same partition count: a message goes to the same partition it came from.
create outbox.event.Person.DLT 3

# Phase 2: CDC straight from the legacy table. The topic name exposes schema and table.
create legacy.public.tb_pes 3
create legacy.public.tb_pes.DLT 3
