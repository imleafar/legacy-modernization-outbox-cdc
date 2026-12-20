#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
base=$(total_mensagens "$TOPICO"); antes=$(processados)

titulo "Derrubar o consumidor (kill, sem desligamento gracioso)"
docker compose kill cadastro-consumer

titulo "Gerar 20 eventos com ele fora do ar"
scripts/gerar-carga.sh 10
esperar 60 "Debezium publicou tudo mesmo sem consumidor" topico_com $((base + 20))
igual "eventos processados enquanto parado" "$(($(processados) - antes))" "0"

titulo "Subir de novo"
docker compose up -d --wait cadastro-consumer 2>/dev/null
# Após um kill, o grupo só libera as partições quando a sessão antiga expira (cerca de 45s).
esperar 120 "consumidor sem atraso (lag 0)" sem_lag
igual "eventos processados depois da volta" "$(($(processados) - antes))" "20"
