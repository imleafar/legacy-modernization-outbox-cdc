#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
inicio=$(agora); base=$(total_mensagens "$TOPICO")

titulo "Cadastrar"
id=$(criar_pessoa "  João da Conceição")
esperar_chegada $((base + 1))
igual "participante criado no cadastro_db" "$(participante "$id")" "JOAO DA CONCEICAO / teste@exemplo.com | 11 99999-0000"

titulo "Alterar"
alterar_pessoa "$id" "João Alterado"
esperar_chegada $((base + 2))
igual "participante alterado" "$(participante "$id")" "JOAO ALTERADO / novo@exemplo.com"

titulo "Remover"
remover_pessoa "$id"
esperar_chegada $((base + 3))
igual "participante removido" "$(participante "$id")" ""

titulo "Log do consumidor"
logs_consumidor "$inicio"
echo "Veja as mensagens: http://localhost:8080/ui/clusters/outbox-poc/all-topics/$TOPICO/messages (chave $id)"
