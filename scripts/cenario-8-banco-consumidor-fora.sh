#!/usr/bin/env bash
# Extra: falha transitória. Mensagens boas esperam o banco voltar, em vez de irem para a DLT.
source "$(dirname "$0")/comum.sh"
inicio=$(agora); base=$(total_mensagens "$TOPICO"); dlt=$(total_mensagens "$TOPICO.DLT"); antes=$(processados)
liberar() { sql postgres "alter role cadastro_user login"; }
ao_sair() { liberar; }

titulo "Cortar o acesso do consumidor ao cadastro_db"
sql postgres "alter role cadastro_user nologin"
sql postgres "select count(pg_terminate_backend(pid)) || ' conexões encerradas' from pg_stat_activity where usename='cadastro_user'"
scripts/gerar-carga.sh 5
esperar 60 "mensagens no tópico" topico_com $((base + 10))
echo "Aguardando 40s: mais tempo do que as 3 retentativas do retry limitado levariam..."
sleep 40
igual "mensagens novas na DLT" "$(($(total_mensagens "$TOPICO.DLT") - dlt))" "0"

titulo "Devolver o acesso"
liberar
esperar 120 "consumidor sem atraso (lag 0)" sem_lag
igual "eventos processados" "$(($(processados) - antes))" "10"
igual "mensagens novas na DLT" "$(($(total_mensagens "$TOPICO.DLT") - dlt))" "0"

titulo "Retentativas no log"
logs_consumidor "$inicio" | grep FALHA | cut -c1-160
