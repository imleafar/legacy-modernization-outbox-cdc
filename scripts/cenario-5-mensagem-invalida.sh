#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
inicio=$(agora); dlt_antes=$(total_mensagens "$TOPICO.DLT")
pessoa=$(uuidgen | tr 'A-Z' 'a-z')

# Formato do console-producer: headers <TAB> chave <TAB> valor
publicar() {
  printf 'id:%s,type:PessoaCadastrada\t%s\t%s\n' "$(uuidgen | tr 'A-Z' 'a-z')" "$pessoa" "$1" |
    kafka kafka-console-producer --topic "$TOPICO" --reader-property parse.headers=true --reader-property parse.key=true
}

titulo "Publicar 2 mensagens inválidas e 1 válida, todas com a mesma chave (mesma partição)"
publicar '{isto não é json'
publicar '{"versao":99,"dados":{}}'
publicar "{\"versao\":2,\"dados\":{\"pessoaId\":\"$pessoa\",\"documento\":\"1\",\"nomeCompleto\":\"Depois do erro\",\"contatos\":[{\"tipo\":\"EMAIL\",\"valor\":\"v2@x.com\"}]}}"
esperar 60 "consumidor sem atraso (lag 0)" sem_lag

igual "mensagens novas na DLT" "$(($(total_mensagens "$TOPICO.DLT") - dlt_antes))" "2"
igual "a válida (contrato v2) passou pela mesma partição" "$(participante "$pessoa")" "DEPOIS DO ERRO / v2@x.com"

titulo "Log do consumidor"
logs_consumidor "$inicio"
echo "O motivo está nos headers kafka_dlt-*: http://localhost:8080/ui/clusters/outbox-poc/all-topics/$TOPICO.DLT/messages"
