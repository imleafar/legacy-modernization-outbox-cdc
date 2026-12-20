#!/usr/bin/env bash
# Uso: scripts/registrar-conector.sh [arquivo.json]
# PUT em /config é idempotente: cria o conector ou atualiza a configuração.
source "$(dirname "$0")/comum.sh"

arquivo=${1:-connectors/outbox-connector.json}
nome=$(jq -r .name "$arquivo")

jq .config "$arquivo" | curl -sS --fail-with-body -X PUT -H 'Content-Type: application/json' \
  --data @- "$CONNECT/connectors/$nome/config" >/dev/null

rodando() { curl -sf "$CONNECT/connectors/$nome/status" | jq -e '.connector.state=="RUNNING" and .tasks[0].state=="RUNNING"'; }
esperar 60 "conector $nome em RUNNING" rodando
