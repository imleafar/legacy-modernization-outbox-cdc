#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
base=$(total_mensagens "$TOPICO"); antes=$(processados)

titulo "Parar o Kafka Connect"
docker compose stop connect 2>/dev/null

titulo "Gerar 10 eventos: a API continua respondendo, porque não depende do Kafka"
scripts/gerar-carga.sh 5
sleep 3
igual "mensagens novas no tópico" "$(($(total_mensagens "$TOPICO") - base))" "0"
echo "Slot (ativo | WAL retido): $(sql postgres "select active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) from pg_replication_slots where slot_name='outbox_slot'")"

titulo "Apagar a outbox inteira antes de o Debezium voltar"
sql pessoa_db "delete from outbox"
igual "linhas na outbox" "$(sql pessoa_db 'select count(*) from outbox')" "0"

titulo "Subir o Connect: ele retoma do WAL, não da tabela"
docker compose up -d --wait connect 2>/dev/null
esperar_chegada $((base + 10))
igual "eventos processados pelo consumidor" "$(($(processados) - antes))" "10"
