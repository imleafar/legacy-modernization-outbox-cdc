#!/usr/bin/env bash
# Usage: scripts/generate-load.sh [count]   (each person produces 2 events: registration and update)
source "$(dirname "$0")/common.sh"
n=${1:-10}
for i in $(seq 1 "$n"); do
  id=$(create_person "Load $i")
  update_person "$id" "Load $i updated"
done
ok "$n people created and updated ($((n * 2)) events)"
