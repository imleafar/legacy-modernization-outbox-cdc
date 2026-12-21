#!/usr/bin/env bash
# Usage: scripts/register-connector.sh [file.json]
# PUT on /config is idempotent: it creates the connector or updates its configuration.
source "$(dirname "$0")/common.sh"

file=${1:-connectors/outbox-connector.json}
name=$(jq -r .name "$file")

jq .config "$file" | curl -sS --fail-with-body -X PUT -H 'Content-Type: application/json' \
  --data @- "$CONNECT/connectors/$name/config" >/dev/null

running() { curl -sf "$CONNECT/connectors/$name/status" | jq -e '.connector.state=="RUNNING" and .tasks[0].state=="RUNNING"'; }
wait_for 60 "connector $name RUNNING" running
