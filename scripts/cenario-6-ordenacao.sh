#!/usr/bin/env bash
source "$(dirname "$0")/comum.sh"
base=$(total_mensagens "$TOPICO")

titulo "30 alterações seguidas em uma pessoa, intercaladas com outra"
id=$(criar_pessoa "Seq 00"); outra=$(criar_pessoa "Outra")
for i in $(seq -w 1 30); do alterar_pessoa "$id" "Seq $i"; alterar_pessoa "$outra" "Outra $i"; done
esperar_chegada $((base + 62))

titulo "Ordem em que o Kafka guardou as mensagens da pessoa $id"
lidas=$(kafka kafka-console-consumer --topic "$TOPICO" --from-beginning --max-messages "$(total_mensagens "$TOPICO")" \
  --timeout-ms 20000 --formatter-property print.key=true 2>/dev/null | grep "^$id" | grep -o 'Seq [0-9]*' | awk '{print $2}' | tr '\n' ' ')
echo "$lidas"
igual "sequência em ordem e sem lacunas" "$lidas" "$(seq -w 0 30 | tr '\n' ' ')"
igual "estado final no consumidor" "$(participante "$id")" "SEQ 30 / novo@exemplo.com"
