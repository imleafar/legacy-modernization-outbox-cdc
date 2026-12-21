# Shared functions. Usage: source "$(dirname "$0")/common.sh"
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

API=http://localhost:8081
CONNECT=http://localhost:8083
TOPIC=outbox.event.Person
BROKER=localhost:19092   # as seen from inside the Kafka container

# Tells the live dashboard which step we are on. If it is turned off, nothing changes.
dashboard() {
  jq -nc --arg l "$1" --arg t "$2" '{level:$l, text:$t}' |
    curl -s -m 1 -H 'Content-Type: application/json' --data-binary @- http://localhost:8084/api/steps >/dev/null 2>&1 || true
}

title() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; dashboard title "$*"; }
ok()    { printf '\033[1;32m[OK] %s\033[0m\n' "$*"; dashboard ok "$*"; }
fail()  { printf '\033[1;31m[FAIL] %s\033[0m\n' "$*"; dashboard fail "$*"; exit 1; }

# Scenario cleanup: redefine on_exit() instead of using "trap ... EXIT".
on_exit() { :; }
finish() { local rc=$?; on_exit || true; dashboard end "$rc"; exit "$rc"; }
case "$(basename "$0")" in
  scenario-*) dashboard scenario "$(basename "$0" .sh)"; trap finish EXIT ;;
esac

# SQL: sql <database> <statement>
sql() { docker compose exec -T postgres psql -U postgres -d "$1" -Atqc "$2"; }

kafka() { local cmd=$1; shift; docker compose exec -T kafka "/opt/kafka/bin/$cmd.sh" --bootstrap-server "$BROKER" "$@"; }

# Total messages ever written to a topic (sum of the end offsets).
total_messages() { kafka kafka-get-offsets --topic "$1" | awk -F: '{s+=$3} END {print s+0}'; }

# wait_for <seconds> <description> <command...>: retries until the command succeeds.
wait_for() {
  local deadline=$((SECONDS + $1)) desc=$2; shift 2
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || fail "timed out: $desc"
    sleep 1
  done
  ok "$desc"
}

# --- Producer API ------------------------------------------------------------
http() { curl -sS -H 'Content-Type: application/json' "$@"; }
new_document() { printf '%05d%06d' $((RANDOM % 100000)) $((RANDOM * RANDOM % 1000000)); }

# create_person <name> → prints the id
create_person() {
  http --fail-with-body "$API/people" \
    -d "{\"document\":\"$(new_document)\",\"name\":\"$1\",\"email\":\"test@example.com\",\"phone\":\"11 99999-0000\"}" | jq -r .id
}
update_person() { http --fail-with-body -X PUT "$API/people/$1" -d "{\"name\":\"$2\",\"email\":\"new@example.com\"}" >/dev/null; }
remove_person() { http --fail-with-body -X DELETE "$API/people/$1"; }

# --- Waits -------------------------------------------------------------------
topic_has() { [ "$(total_messages "$TOPIC")" -ge "$1" ]; }

# Zero lag on every partition. "-" = partition with no committed offset yet (only fine if empty).
no_lag() {
  kafka kafka-consumer-groups --describe --group registry-consumer 2>/dev/null |
    awk -v t="$TOPIC" '$2==t {n++; if ($6!="0" && !($6=="-" && $5=="0")) bad=1} END {exit (n==0 || bad)}'
}

# wait_delivery <expected total in topic>: published to Kafka AND consumed.
wait_delivery() {
  wait_for 60 "topic $TOPIC has at least $1 messages" topic_has "$1"
  wait_for 60 "consumer caught up (lag 0)" no_lag
}

participant() { sql registry_db "select normalized_name || ' / ' || contact from participant where source_person_id='$1'"; }
processed()   { sql registry_db "select count(*) from processed_events"; }
consumer_logs() { docker compose logs --no-log-prefix --since "$1" registry-consumer | grep -E 'RECEIVED|PROCESSED|DUPLICATE|FAILED  |DLT  ' | sed -E 's/^.* : //' || true; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
equals() { [ "$2" = "$3" ] && ok "$1 ($2)" || fail "$1: expected '$3', got '$2'"; }
