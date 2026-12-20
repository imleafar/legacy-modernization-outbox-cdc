#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
# Inclui atualizado_em: qualquer regravação, mesmo com os mesmos valores, muda a assinatura.
assinatura() { sql cadastro_db "select count(*) || ':' || coalesce(md5(string_agg(p::text, ',' order by id)), '') from participante p"; }

scripts/gerar-carga.sh 3
sleep 3
esperar 60 "consumidor sem atraso (lag 0)" sem_lag
estado=$(assinatura); eventos=$(processados)

titulo "Parar o consumidor e voltar o offset para o início"
docker compose stop cadastro-consumer 2>/dev/null
vazio() { kafka kafka-consumer-groups --describe --state --group cadastro-consumer | grep -q Empty; }
esperar 90 "grupo sem membros ativos" vazio
kafka kafka-consumer-groups --group cadastro-consumer --topic "$TOPICO" --reset-offsets --to-earliest --execute

titulo "Subir: o tópico inteiro é reentregue"
inicio=$(agora)
docker compose up -d --wait cadastro-consumer 2>/dev/null
esperar 120 "consumidor sem atraso (lag 0)" sem_lag

duplicadas=$(logs_consumidor "$inicio" | grep -c DUPLICADA || true)
echo "Mensagens no tópico: $(total_mensagens "$TOPICO") | ignoradas como duplicadas: $duplicadas"
[ "$duplicadas" -gt 0 ] || falha "nenhuma duplicada: a reentrega não aconteceu"
igual "tabela participante intacta" "$(assinatura)" "$estado"
igual "eventos_processados intacta" "$(processados)" "$eventos"
