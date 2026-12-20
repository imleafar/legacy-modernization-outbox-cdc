#!/bin/bash
set -euo pipefail

criar() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}

# 3 partições: ordem garantida por chave (pessoa), não no tópico inteiro.
criar outbox.event.Pessoa 3
# A DLT tem o mesmo número de partições: a mensagem vai para a partição de origem.
criar outbox.event.Pessoa.DLT 3

# Fase 2: CDC direto da tabela legada. O nome do tópico expõe schema e tabela.
criar legado.public.tb_pes 3
criar legado.public.tb_pes.DLT 3
