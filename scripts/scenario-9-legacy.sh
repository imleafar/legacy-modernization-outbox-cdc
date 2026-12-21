#!/usr/bin/env bash
# Phase 2: CDC straight from a business table, with translation in the consumer.
source "$(dirname "$0")/common.sh"
TOPIC=legacy.public.tb_pes          # the functions in common.sh now look at this topic
code=$((RANDOM * 1000 + RANDOM % 1000))
sql_legacy() { sql legacy_db "$1"; }
# Same rule as LegacyTranslator: "namespace-less" UUID v3 = md5 with version and variant bits.
person_id() { sql postgres "select encode(set_byte(set_byte(b,6,(get_byte(b,6)&15)|48),8,(get_byte(b,8)&63)|128),'hex')::uuid from (select decode(md5('legacy:tb_pes:person:$1'),'hex') b) x"; }
on_exit() {  # restores the original column name, even if the scenario fails halfway
  sql_legacy "do \$\$ begin
    if exists (select from information_schema.columns where table_name='tb_pes' and column_name='nm_person')
    then alter table tb_pes rename nm_person to nm_pes; end if; end \$\$"
}

start=$(now)
scripts/register-connector.sh connectors/legacy-connector.json
id=$(person_id "$code")
base=$(total_messages "$TOPIC"); before=$(processed)

title "INSERT made by the legacy system"
sql_legacy "insert into tb_pes values ($code, '99988877766', 'José Legacy', 'jose@legacy.com', '11', '98888-7777', 'A')"
wait_delivery $((base + 1))
equals "translated to the consumer's model" "$(participant "$id")" "JOSE LEGACY / jose@legacy.com | 11 98888-7777"

title "Three UPDATEs in the SAME transaction, one of them changing nothing"
sql_legacy "begin; update tb_pes set nr_tel='1' where cd_pes=$code; update tb_pes set nr_tel='2' where cd_pes=$code; update tb_pes set nr_tel=nr_tel where cd_pes=$code; commit"
wait_delivery $((base + 4))
equals "messages generated (one per row touched, not per business fact)" "$(($(total_messages "$TOPIC") - base - 1))" "3"
equals "each change got its own id derived from the LSN" "$(($(processed) - before))" "4"
equals "final state" "$(participant "$id")" "JOSE LEGACY / jose@legacy.com | 11 2"

title "Soft delete: in the database it is just an UPDATE; only the ACL knows what it means"
sql_legacy "update tb_pes set st_reg='I' where cd_pes=$code"
wait_delivery $((base + 5))
equals "participant removed" "$(participant "$id")" ""

title "Hard DELETE: produces the change plus a tombstone"
sql_legacy "delete from tb_pes where cd_pes=$code"
wait_delivery $((base + 7))

title "Coupling: the legacy system renames a column"
dlt=$(total_messages "$TOPIC.DLT")
sql_legacy "alter table tb_pes rename nm_pes to nm_person"
sql_legacy "insert into tb_pes values ($((code + 1)), '1', 'Goes to the DLT', null, null, null, 'A')"
wait_delivery $((base + 8))
equals "message went to the DLT (the column was the contract)" "$(($(total_messages "$TOPIC.DLT") - dlt))" "1"

title "Consumer log"
docker compose logs --no-log-prefix --since "$start" registry-consumer | grep -E 'PROCESSED|DUPLICATE|TOMBSTONE|DLT  ' | sed -E 's/^.* : //'
