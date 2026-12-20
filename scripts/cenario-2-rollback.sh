#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
cpf=$(cpf_novo)
outbox_antes=$(sql pessoa_db "select n_tup_ins from pg_stat_user_tables where relname='outbox'")
topico_antes=$(total_mensagens "$TOPICO")
gravados() { sql pessoa_db "select (select count(*) from pessoa where cpf='$cpf') + (select count(*) from outbox where payload->'dados'->>'documento'='$cpf')"; }

titulo "POST com simularFalha=true (grava pessoa e outbox, e falha antes do commit)"
http "$API/pessoas?simularFalha=true" -d "{\"cpf\":\"$cpf\",\"nome\":\"Nunca existiu\"}"; echo
igual "linhas em pessoa + outbox para o CPF" "$(gravados)" "0"

titulo "O INSERT na outbox chegou a ser executado e foi desfeito"
# n_tup_ins conta também inserts desfeitos por rollback.
inseriu() { [ "$(sql pessoa_db "select n_tup_ins from pg_stat_user_tables where relname='outbox'")" -gt "$outbox_antes" ]; }
esperar 20 "estatística do PostgreSQL registra o INSERT desfeito" inseriu

titulo "Controle: um cadastro normal em seguida"
# Se o evento desfeito tivesse vazado, o tópico cresceria 2 e não 1.
criar_pessoa "Controle" >/dev/null
esperar_chegada $((topico_antes + 1))
igual "mensagens novas no tópico" "$(($(total_mensagens "$TOPICO") - topico_antes))" "1"
