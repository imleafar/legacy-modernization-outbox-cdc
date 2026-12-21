# Modernizing a legacy system without switching it off: Transactional Outbox + CDC with Debezium and Kafka

[![CI](https://github.com/imleafar/legacy-modernization-outbox-cdc/actions/workflows/ci.yml/badge.svg)](https://github.com/imleafar/legacy-modernization-outbox-cdc/actions/workflows/ci.yml) ![Java 25](https://img.shields.io/badge/Java-25-orange) ![Spring Boot 4](https://img.shields.io/badge/Spring%20Boot-4.1-6DB33F) ![Kafka](https://img.shields.io/badge/Kafka-4.3%20KRaft-231F20) ![Debezium](https://img.shields.io/badge/Debezium-3.7-91D443) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)

![Live dashboard: real messages flowing from the services through Debezium and Kafka to the consumer, including invalid ones going to the DLT](docs/dashboard-demo.gif)

*The live dashboard at 1/4 speed: scenario 1 (create, update, remove a person) followed by scenario 5 (two invalid messages go to the dead letter topic, the valid one is processed).*

## The challenge

Every successful system eventually becomes legacy. One day it has a database nobody is allowed to touch, columns like `nm_pes` and `st_reg`, rules hidden in triggers and a queue of other systems depending on it. Rewriting everything at once and flipping the switch over a weekend is the shortest road to disaster.

The alternative is the **Strangler Fig** pattern: the new system grows **alongside** the old one, takes over one responsibility at a time, and the legacy gradually becomes obsolete until it can be switched off without anyone noticing. In practice that raises hard questions:

- How does the new system learn what happens in the legacy one **without changing the legacy code**?
- How does the new system publish its own events **without a dual write** (writing to the database and to the broker and hoping both succeed)?
- How do you keep the old model (`tb_pes`, `st_reg='I'`) from leaking into the new one?
- What happens when the consumer goes down, a message arrives twice or out of order, or the legacy renames a column?

This project is my hands-on answer to those questions: a complete Docker environment with **automated scenarios that prove (or break) each guarantee**, and a live dashboard that shows real messages flowing through the system.

## The strategy

```text
   BEFORE                     TRANSITION (this project)                   AFTER
┌─────────┐        ┌─────────┐   table CDC      ┌──────────────┐      ┌──────────────┐
│ Legacy  │        │ Legacy  │ ───────────────▶ │              │      │              │
│ tb_pes  │   ──▶  │ tb_pes  │                  │  registry    │ ──▶  │  registry    │
└─────────┘        └─────────┘                  │  (ACL)       │      │              │
                   ┌─────────┐  outbox + CDC    │              │      │              │
                   │ person- │ ───────────────▶ │              │      │              │
                   │ service │                  └──────────────┘      └──────────────┘
                   └─────────┘                                         legacy switched off
```

1. **Read the legacy without touching it.** Debezium reads the legacy database's WAL (table CDC) and publishes every change to Kafka. Zero lines changed in the old system.
2. **Isolate the old model in an Anti-Corruption Layer.** `registry-consumer` translates `tb_pes` into the new model (`LegacyTranslator`). Only the ACL knows that `st_reg='I'` means deletion.
3. **Build the new system the right way.** `person-service` writes the data and the event **in the same transaction** (Transactional Outbox). Debezium publishes from the outbox, with an explicit, versioned contract.
4. **Switch the legacy off once nobody depends on it.** Since the consumer already accepts both sources with the same guarantees (idempotency, ordering, DLT), changing the source is a business decision, not a risky migration.

## Why not just publish to a queue?

The simplest way to modernize would be to make both applications, the legacy and the new one, talk only through a queue: each one saves to its own database and then publishes a message. No Debezium, no Kafka Connect, no replication slots.

The problem is that this is a **dual write**: two separate systems (database and broker) with no shared transaction. Any crash or error between the two steps leaves them disagreeing:

| What happens | Result |
|---|---|
| Message published, then the database transaction fails or rolls back | A **phantom event**: consumers act on something that never happened |
| Database commits, then publishing fails (broker down, timeout, process killed) | A **lost event**: consumers never find out |
| Publishing inside the transaction, before the commit | Still a phantom event if the commit fails, and the transaction now waits on the broker |

To live with that you would have to handle the inconsistency yourself: retries, reconciliation jobs comparing both sides, compensating messages. And on the legacy side, publishing to a queue means changing code nobody is allowed to touch.

**CDC removes the gap.** The event is only read from the WAL after the commit, so it exists if and only if the data exists:

- with the **outbox**, the new service writes data and event in one local transaction;
- with **table CDC**, the legacy publishes changes without a single line of new code.

**The price is infrastructure.** Someone has to run and monitor Kafka Connect and Debezium, enable logical replication (`wal_level=logical`), watch replication slots so a stalled one does not fill the disk, and handle connector failover. That is real operational complexity, and it is why it pays off mostly when losing or inventing an event is unacceptable. If an occasional inconsistency is tolerable and easy to fix, the plain queue may be the right call.

| | Queue only (dual write) | Outbox / table CDC |
|---|---|---|
| Consistency between data and event | Not guaranteed: you handle the gaps | Guaranteed: only committed changes are published |
| Change to the legacy code | Required (it must publish) | None (table CDC) |
| Infrastructure | Broker only | Broker + Kafka Connect + Debezium + logical replication |
| Operational effort | Low | Higher: slots, WAL retention, connectors |
| Good fit | Inconsistency is tolerable or cheap to repair | Every event must match the database |

## What I learned

- **Dual write is the bug that never shows up in a unit test.** Outbox + CDC removes the problem at the root: PostgreSQL logical decoding only delivers what was committed.
- **"Exactly once" is marketing; "at least once + idempotency" is engineering.** The `event_id` written in the same transaction as the data turns redelivery into a single effect.
- **Table CDC moves the cost from the producer to every consumer.** The physical schema becomes the contract: in scenario 9, renaming a column in the legacy sends the message to the DLT.
- **Not every failure is the same.** An untranslatable message goes to the DLT immediately; a database outage waits with unlimited retries, so good messages are never thrown away.
- **Infrastructure has silent traps**: a stalled replication slot fills the disk, and an idle producer without a heartbeat retains WAL from other databases.

The rest of this README is the technical manual: how to run it, the scenarios, what the POC proves and what it does **not** prove.

## Architecture

One service writes the business data and the event **in the same transaction**. Debezium reads the event from the PostgreSQL WAL and publishes it to Kafka. Another service, with its own database and model, consumes it and applies it idempotently.

```mermaid
flowchart LR
    client([Client]) -->|POST / PUT / DELETE| ps[person-service]
    subgraph person_db
        p[(person)]
        o[(outbox)]
    end
    ps -->|same transaction| p
    ps -->|same transaction| o
    o -.->|WAL: commits only| dbz[Debezium<br/>Kafka Connect<br/>+ EventRouter]
    dbz -->|key = aggregate_id<br/>headers id, type| t[[outbox.event.Person]]
    t --> rc[registry-consumer<br/>ACL]
    rc -->|permanent failure| dlt[[outbox.event.Person.DLT]]
    subgraph registry_db
        pa[(participant)]
        pe[(processed_events)]
    end
    rc -->|same transaction| pa
    rc -->|same transaction| pe

    subgraph phase2 [Phase 2: legacy]
        l[(legacy_db.tb_pes)] -.->|WAL| dbz2[Debezium<br/>no EventRouter]
        dbz2 --> tl[[legacy.public.tb_pes]]
    end
    tl --> rc
```

## Running it

You need Docker (about 6 GB of memory), `jq` and, for the tests only, JDK 25. Maven comes through the wrapper.

```bash
docker compose up -d --build --wait
scripts/register-connector.sh        # registers connectors/outbox-connector.json
```

| What | Where |
|---|---|
| **Live dashboard** | http://localhost:8084 |
| Kafka UI | http://localhost:8080 |
| person-service | http://localhost:8081/people |
| registry-consumer (health only) | http://localhost:8082/actuator/health |
| Kafka Connect | http://localhost:8083/connectors |
| PostgreSQL | `localhost:5432`, user and password `postgres` |

```bash
docker compose logs -f registry-consumer   # RECEIVED, PROCESSED, DUPLICATE, FAILED, DLT
./mvnw test                                # tests with Testcontainers
docker compose down -v                     # removes everything, including data
```

The scripts in `infra/postgres` only run on an empty volume. If you change one, recreate it with `down -v`.

## Scenarios

Each script runs the scenario, checks the result and exits with an error if the guarantee does not hold. CI runs all of them on every push.

| # | Command | What it does |
|---|---|---|
| 1 | `scripts/scenario-1-happy-path.sh` | Creates, updates and removes a person, checking `registry_db` at each step |
| 2 | `scripts/scenario-2-rollback.sh` | Fails before commit. Nothing in `person`, `outbox` or Kafka |
| 3 | `scripts/scenario-3-consumer-down.sh` | Kills the consumer, generates 20 events and brings it back |
| 4 | `scripts/scenario-4-duplicates.sh` | Rewinds the offset to the start and redelivers the whole topic |
| 5 | `scripts/scenario-5-invalid-message.sh` | Broken JSON and version 99 go to the DLT; the next message goes through |
| 6 | `scripts/scenario-6-ordering.sh` | 30 updates to the same person, interleaved with another one |
| 7 | `scripts/scenario-7-debezium-stopped.sh` | Stops Connect, generates events, **deletes the outbox** and starts it again |
| 8 | `scripts/scenario-8-consumer-db-down.sh` | Extra: the consumer's database being down does not send good messages to the DLT |
| 9 | `scripts/scenario-9-legacy.sh` | Phase 2: CDC straight from a table |

`scripts/generate-load.sh 100` creates 100 people and 200 events.

### Live dashboard

Open http://localhost:8084 and run any scenario in the terminal. The flow diagram shows what was **observed**, not a canned animation: if a guarantee breaks, the failure shows up.

- Each dot is a real message. Click it, or its row in the table, to see its path, headers and body.
- A node with a dashed red border is stopped. The counters (outbox, retained WAL, lag, DLT) are read every second.
- **Speed** goes down to 1/10. In **Replay**, pick a previous run and watch it at your own pace.
- Above 25 simultaneous dots, an arrow shows only a counter (`×33`).

| Source | What it provides |
|---|---|
| `person-service` and `registry-consumer` logs | Commit, rollback and the outcome of each message |
| Kafka topics, via `assign()` and no group | Publication, headers and body |
| PostgreSQL (read-only `dashboard` role) and the Kafka API | Counters |
| `docker ps` | Who is up |
| `scripts/common.sh` | Current scenario and step |

Limits: the WAL → Debezium hop is inferred from the arrival in Kafka. History is kept in memory (5,000 events) and is lost when the dashboard restarts.

> **Security:** the dashboard mounts the Docker socket, which amounts to full control of the machine's Docker, even with `:ro`. That is why its port only listens on `127.0.0.1`. Do not take this beyond a local POC. To run without it: `docker compose stop dashboard`. The scenarios work the same.

### By hand

```bash
# 1. Happy path
curl -s localhost:8081/people -H 'Content-Type: application/json' \
  -d '{"document":"12345678901","name":"John Smith","email":"john@x.com","phone":"11 99999-0000"}'
curl -s -X PUT localhost:8081/people/<id> -H 'Content-Type: application/json' -d '{"name":"John Doe"}'
curl -s -X DELETE localhost:8081/people/<id>
docker compose exec postgres psql -U postgres registry_db -c 'select * from participant'

# 2. Rollback (also works on PUT and DELETE)
curl -s 'localhost:8081/people?simulateFailure=true' -H 'Content-Type: application/json' \
  -d '{"document":"99999999999","name":"Never existed"}'
docker compose exec postgres psql -U postgres person_db -c "select * from person where document='99999999999'"

# 3. Consumer down
docker compose kill registry-consumer && scripts/generate-load.sh 10 && docker compose up -d registry-consumer

# 4. Duplicates (with the consumer stopped)
docker compose stop registry-consumer
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 \
  --group registry-consumer --topic outbox.event.Person --reset-offsets --to-earliest --execute
docker compose start registry-consumer

# 5. Invalid message: in Kafka UI, "Produce Message" on outbox.event.Person with any text

# 7. Debezium stopped
docker compose stop connect && scripts/generate-load.sh 5
docker compose exec postgres psql -U postgres -c 'select slot_name, active, restart_lsn from pg_replication_slots'
docker compose start connect
```

For scenario 6, update the same person several times and filter by its id in Kafka UI: all its messages are in the same partition, in order.

## What this POC proves

| Guarantee | Scenarios | Why it works |
|---|---|---|
| **Atomic publication** | 2 | Data and event are in the same transaction, and logical decoding only delivers committed transactions. There is no dual write (database and broker) |
| **At-least-once delivery** | 3, 7, 8 | The slot retains the WAL until Debezium confirms it. The consumer only commits the offset after the database commit |
| **Idempotency** | 4 | `event_id` is the PK and is written in the same transaction as the data. A repeated delivery becomes a single effect |
| **Per-key ordering** | 6 | Key = `aggregate_id`, therefore the same partition. Blocking retry does not let the next message jump ahead |
| **Failure isolation** | 5, 8 | An untranslatable message is moved out of the way through the DLT; an infrastructure failure waits |
| **Service autonomy** | 1, 3, 7 | The producer does not depend on Kafka, and each user can only access its own database |

### What it does not prove

- **Exactly-once delivery.** What exists is repeatable delivery with a single effect.
- **High availability.** There is one broker and one PostgreSQL. Database failover needs care with the slot.
- **Ordering after the DLT.** Later messages for the same person keep flowing. Since `PersonUpdated` carries the full state, the next event fixes the record, but reprocessing the DLT later could apply an old state. The fix would be to carry the aggregate version in the event and ignore lower versions.

## Decisions worth understanding

**Outbox cleanup.** A job deletes rows older than 1 hour (`OUTBOX_RETENTION`, `OUTBOX_INTERVAL`) without asking Debezium. This is safe because Debezium reads the WAL, not the table: scenario 7 deletes everything before it comes back and nothing is lost. The exception is the window **before the connector is first registered**: there is no slot yet, and a deleted row is a lost event. The publication only includes `INSERT`, so the deletes never even reach Debezium. Without that, the EventRouter would drop them anyway. To watch the cleanup in action: `OUTBOX_RETENTION=10s OUTBOX_INTERVAL=5s docker compose up -d person-service`.

**Heartbeat.** The WAL belongs to the whole instance, but each slot only advances with activity in its own database. Without a heartbeat, an idle producer would let traffic from the other databases pile up WAL. The connector emits `pg_logical_emit_message` every 10s, no table needed.

**A stalled slot fills the disk.** With Connect down, the WAL grows without bound. In production, monitor `pg_replication_slots` and consider `max_slot_wal_keep_size`, which protects the disk at the cost of invalidating the slot.

**Where failures go** (`ErrorHandling.java`):

| Failure | Handling |
|---|---|
| Translation or unsupported version | DLT right away: retrying will not change the outcome |
| Database unavailable | Retry with backoff (up to 30s), with no limit |
| Unexpected | 3 retries with backoff, then DLT |

**Event version.** The `version` field is in the body. The producer emits v1; the consumer accepts v1 and v2 (contacts as a list). That is how a contract evolves: first the consumer learns the new version, then the producer starts emitting it.

**Retention of `processed_events`.** The POC does not purge it. In production, keep it longer than the topic's retention.

**Personal data.** Events carry the document number and contact details, which stay in Kafka until retention expires, even after removal. In production, consider slimming the payload or encrypting per data subject.

**Passwords** are in plain text because this is a local POC.

## Phase 2: table CDC vs. outbox CDC

`scripts/scenario-9-legacy.sh` registers a second connector that reads `legacy_db.tb_pes` directly, as we would with a legacy system we cannot change. The translation lives in `LegacyTranslator.java`; compare it with `PersonEventTranslator.java`.

| | Outbox CDC | Table CDC |
|---|---|---|
| What arrives | A business fact (`PersonUpdated`) | "A row changed" (`op`, `before`, `after`) |
| Contract | Explicit and versioned | The physical schema. Renaming a column sent the message to the DLT |
| Owner of the meaning | The producer | The consumer: the ACL must know that `st_reg='I'` means deletion |
| Granularity | One event per operation | One message per row touched: 3 `UPDATE`s produced 3 messages, even the one that changed nothing |
| Aggregate spread over tables | One complete event | One message per table, and the consumer reassembles it |
| Event id | The outbox UUID | Does not exist; derived from LSN + operation + key |
| New snapshot | Only what is left in the outbox | The whole table comes back with a new LSN: it is re-applied (upsert), not deduplicated |
| Deletion | Its own event | `DELETE` with only the PK in `before`, plus a tombstone |
| Change in the source system | Must write to the outbox | None in the code |
| When to use | Systems you control | A legacy you cannot change, as a transition step |

**Conclusion:** table CDC removes the cost from the producer and hands it to every consumer. If there is more than one consumer of the legacy, it is worth having a single translator that publishes domain events to its own topic, so the others never need to know `tb_pes`.

**On a real Oracle database** the connector changes (LogMiner or XStream), so does the position (`scn` instead of `lsn`) and the prerequisites (ARCHIVELOG and supplemental logging). The SCN alone does not identify a change, because several can share the same value. Revisit the deduplication key before reusing this POC's rule.

## Versions

Java 25, Spring Boot 4.1.3, PostgreSQL 16.16, Kafka 4.3.2 (KRaft), Debezium 3.7.1.Final and kafbat/kafka-ui 1.5.1. The UI is the maintained fork: provectuslabs has not published an image since April 2024.

## License

[MIT](LICENSE)
