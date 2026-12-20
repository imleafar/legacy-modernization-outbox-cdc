#!/usr/bin/env bash
# Fase 2: CDC direto de uma tabela de negócio, com tradução no consumidor.
source "$(dirname "$0")/comum.sh"
TOPICO=legado.public.tb_pes          # as funções de comum.sh passam a olhar este tópico
cod=$((RANDOM * 1000 + RANDOM % 1000))
sql_legado() { sql legado_db "$1"; }
# Mesma regra do TradutorLegado: UUID v3 "sem namespace" = md5 com bits de versão e variante.
pessoa_id() { sql postgres "select encode(set_byte(set_byte(b,6,(get_byte(b,6)&15)|48),8,(get_byte(b,8)&63)|128),'hex')::uuid from (select decode(md5('legado:tb_pes:pessoa:$1'),'hex') b) x"; }
ao_sair() {  # devolve o nome original da coluna, mesmo se o cenário falhar no meio
  sql_legado "do \$\$ begin
    if exists (select from information_schema.columns where table_name='tb_pes' and column_name='nm_pessoa')
    then alter table tb_pes rename nm_pessoa to nm_pes; end if; end \$\$"
}

inicio=$(agora)
scripts/registrar-conector.sh connectors/legado-connector.json
id=$(pessoa_id "$cod")
base=$(total_mensagens "$TOPICO"); antes=$(processados)

titulo "INSERT feito pelo sistema legado"
sql_legado "insert into tb_pes values ($cod, '99988877766', 'José Legado', 'jose@legado.com', '11', '98888-7777', 'A')"
esperar_chegada $((base + 1))
igual "traduzido para o modelo do consumidor" "$(participante "$id")" "JOSE LEGADO / jose@legado.com | 11 98888-7777"

titulo "Três UPDATEs na MESMA transação, um deles sem mudar nada"
sql_legado "begin; update tb_pes set nr_tel='1' where cd_pes=$cod; update tb_pes set nr_tel='2' where cd_pes=$cod; update tb_pes set nr_tel=nr_tel where cd_pes=$cod; commit"
esperar_chegada $((base + 4))
igual "mensagens geradas (uma por linha tocada, não por fato de negócio)" "$(($(total_mensagens "$TOPICO") - base - 1))" "3"
igual "cada mudança teve id próprio derivado do LSN" "$(($(processados) - antes))" "4"
igual "estado final" "$(participante "$id")" "JOSE LEGADO / jose@legado.com | 11 2"

titulo "Exclusão lógica: no banco é só um UPDATE; quem sabe o significado é a ACL"
sql_legado "update tb_pes set st_reg='I' where cd_pes=$cod"
esperar_chegada $((base + 5))
igual "participante removido" "$(participante "$id")" ""

titulo "DELETE físico: gera a mudança e mais um tombstone"
sql_legado "delete from tb_pes where cd_pes=$cod"
esperar_chegada $((base + 7))

titulo "Acoplamento: o legado renomeia uma coluna"
dlt=$(total_mensagens "$TOPICO.DLT")
sql_legado "alter table tb_pes rename nm_pes to nm_pessoa"
sql_legado "insert into tb_pes values ($((cod + 1)), '1', 'Vai para a DLT', null, null, null, 'A')"
esperar_chegada $((base + 8))
igual "mensagem foi para a DLT (a coluna era o contrato)" "$(($(total_mensagens "$TOPICO.DLT") - dlt))" "1"

titulo "Log do consumidor"
docker compose logs --no-log-prefix --since "$inicio" cadastro-consumer | grep -E 'PROCESSADA|DUPLICADA|TOMBSTONE|DLT  ' | sed -E 's/^.* : //'
