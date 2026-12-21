# Modernizando um legado sem desligá-lo: Transactional Outbox + CDC com Debezium e Kafka

[![CI](https://github.com/imleafar/legacy-modernization-outbox-cdc/actions/workflows/ci.yml/badge.svg)](https://github.com/imleafar/legacy-modernization-outbox-cdc/actions/workflows/ci.yml) ![Java 25](https://img.shields.io/badge/Java-25-orange) ![Spring Boot 4](https://img.shields.io/badge/Spring%20Boot-4.1-6DB33F) ![Kafka](https://img.shields.io/badge/Kafka-4.3%20KRaft-231F20) ![Debezium](https://img.shields.io/badge/Debezium-3.7-91D443) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)

## O desafio

Todo sistema que dá certo vira legado. Um dia ele tem um banco que ninguém pode alterar, colunas como `nm_pes` e `st_reg`, regras escondidas em triggers e uma fila de sistemas dependendo dele. Reescrever tudo de uma vez e virar a chave num fim de semana é o caminho mais curto para o desastre.

A alternativa é o padrão **Strangler Fig**: o sistema novo nasce **ao lado** do antigo, assume uma responsabilidade por vez, e o legado vai ficando obsoleto até poder ser desligado sem ninguém perceber. Na prática isso levanta perguntas difíceis:

- Como o sistema novo fica sabendo do que acontece no legado, **sem mexer no código do legado**?
- Como o sistema novo publica os próprios eventos **sem escrita dupla** (gravar no banco e no broker e torcer para os dois darem certo)?
- Como impedir que o modelo antigo (`tb_pes`, `st_reg='I'`) contamine o modelo novo?
- O que acontece quando o consumidor cai, a mensagem chega duplicada, fora de ordem, ou o legado renomeia uma coluna?

Este projeto é a minha resposta prática a essas perguntas: um ambiente completo em Docker, com **cenários automatizados que provam (ou derrubam) cada garantia** e um painel que mostra as mensagens reais atravessando o sistema.

## A estratégia

```text
   ANTES                      TRANSIÇÃO (este projeto)                    DEPOIS
┌─────────┐        ┌─────────┐  CDC de tabela   ┌──────────────┐      ┌──────────────┐
│ Legado  │        │ Legado  │ ───────────────▶ │              │      │              │
│ tb_pes  │   ──▶  │ tb_pes  │                  │  cadastro    │ ──▶  │  cadastro    │
└─────────┘        └─────────┘                  │  (ACL)       │      │              │
                   ┌─────────┐  Outbox + CDC    │              │      │              │
                   │ pessoa- │ ───────────────▶ │              │      │              │
                   │ service │                  └──────────────┘      └──────────────┘
                   └─────────┘                                         legado desligado
```

1. **Ler o legado sem tocá-lo.** O Debezium lê o WAL do banco legado (CDC de tabela) e publica cada mudança no Kafka. Zero linhas alteradas no sistema antigo.
2. **Isolar o modelo antigo numa Anti-Corruption Layer.** O `cadastro-consumer` traduz `tb_pes` para o modelo novo (`TradutorLegado`). Só a ACL sabe que `st_reg='I'` significa exclusão.
3. **Construir o sistema novo do jeito certo.** O `pessoa-service` grava o dado e o evento **na mesma transação** (Transactional Outbox). O Debezium publica a partir da outbox, com contrato explícito e versionado.
4. **Desligar o legado quando ninguém mais depender dele.** Como o consumidor já aceita as duas fontes com as mesmas garantias (idempotência, ordem, DLT), a troca de fonte é uma decisão de negócio, não uma migração arriscada.

## O que eu aprendi

- **Escrita dupla é o bug que não aparece em teste unitário.** Outbox + CDC elimina o problema na raiz: a decodificação lógica do PostgreSQL só entrega o que foi commitado.
- **"Exatamente uma vez" é marketing; "pelo menos uma vez + idempotência" é engenharia.** O `event_id` gravado na mesma transação do dado transforma reentrega em efeito único.
- **CDC de tabela transfere o custo do produtor para cada consumidor.** O schema físico vira contrato: no cenário 9, renomear uma coluna no legado manda a mensagem para a DLT.
- **Nem toda falha é igual.** Mensagem intraduzível vai para a DLT na hora; banco fora do ar espera com retry infinito, para não jogar mensagem boa fora.
- **Infraestrutura tem armadilhas silenciosas**: slot de replicação parado enche o disco, produtor ocioso sem heartbeat retém WAL de outros bancos.

O resto deste README é o manual técnico: como subir, os cenários, o que a POC prova e o que ela **não** prova.

## Arquitetura

Um serviço grava o dado de negócio e o evento **na mesma transação**. O Debezium lê o evento no WAL do PostgreSQL e o publica no Kafka. Outro serviço, com banco e modelo próprios, consome e aplica de forma idempotente.

```mermaid
flowchart LR
    cliente([Cliente]) -->|POST / PUT / DELETE| ps[pessoa-service]
    subgraph pessoa_db
        p[(pessoa)]
        o[(outbox)]
    end
    ps -->|mesma transação| p
    ps -->|mesma transação| o
    o -.->|WAL: só commits| dbz[Debezium<br/>Kafka Connect<br/>+ EventRouter]
    dbz -->|chave = aggregate_id<br/>headers id, type| t[[outbox.event.Pessoa]]
    t --> cc[cadastro-consumer<br/>ACL]
    cc -->|falha definitiva| dlt[[outbox.event.Pessoa.DLT]]
    subgraph cadastro_db
        pa[(participante)]
        ep[(eventos_processados)]
    end
    cc -->|mesma transação| pa
    cc -->|mesma transação| ep

    subgraph fase2 [Fase 2: legado]
        l[(legado_db.tb_pes)] -.->|WAL| dbz2[Debezium<br/>sem EventRouter]
        dbz2 --> tl[[legado.public.tb_pes]]
    end
    tl --> cc
```

## Subir

Você precisa de Docker (cerca de 6 GB de memória), `jq` e, só para os testes, um JDK 25. O Maven vem pelo wrapper.

```bash
docker compose up -d --build --wait
scripts/registrar-conector.sh        # registra connectors/outbox-connector.json
```

| O quê | Onde |
|---|---|
| **Painel ao vivo** | http://localhost:8084 |
| Kafka UI | http://localhost:8080 |
| pessoa-service | http://localhost:8081/pessoas |
| cadastro-consumer (só health) | http://localhost:8082/actuator/health |
| Kafka Connect | http://localhost:8083/connectors |
| PostgreSQL | `localhost:5432`, usuário e senha `postgres` |

```bash
docker compose logs -f cadastro-consumer   # RECEBIDA, PROCESSADA, DUPLICADA, FALHA, DLT
./mvnw test                                # testes com Testcontainers
docker compose down -v                     # apaga tudo, inclusive os dados
```

Os scripts em `infra/postgres` só rodam com o volume vazio. Se mudar algum, recrie com `down -v`.

## Cenários

Cada script executa o cenário, confere o resultado e termina com erro se a garantia não valer.

| # | Comando | O que faz |
|---|---|---|
| 1 | `scripts/cenario-1-caminho-feliz.sh` | Cria, altera e remove uma pessoa, conferindo o `cadastro_db` a cada passo |
| 2 | `scripts/cenario-2-rollback.sh` | Falha antes do commit. Nada em `pessoa`, `outbox` ou Kafka |
| 3 | `scripts/cenario-3-consumidor-fora.sh` | Mata o consumidor, gera 20 eventos e sobe de novo |
| 4 | `scripts/cenario-4-duplicidade.sh` | Volta o offset ao início e reentrega o tópico inteiro |
| 5 | `scripts/cenario-5-mensagem-invalida.sh` | JSON quebrado e versão 99 vão para a DLT; a mensagem seguinte passa |
| 6 | `scripts/cenario-6-ordenacao.sh` | 30 alterações na mesma pessoa, intercaladas com outra |
| 7 | `scripts/cenario-7-debezium-parado.sh` | Para o Connect, gera eventos, **apaga a outbox** e sobe de novo |
| 8 | `scripts/cenario-8-banco-consumidor-fora.sh` | Extra: banco do consumidor indisponível não manda mensagem boa para a DLT |
| 9 | `scripts/cenario-9-legado.sh` | Fase 2: CDC direto de uma tabela |

`scripts/gerar-carga.sh 100` cria 100 pessoas e 200 eventos.

### Painel ao vivo

Abra http://localhost:8084 e rode qualquer cenário no terminal. O fluxograma mostra o que **foi observado**, não uma animação pronta: se a garantia falhar, a falha aparece.

- Cada bolinha é uma mensagem real. Clique nela, ou na tabela, para ver caminho, headers e corpo.
- Um nó com borda vermelha tracejada está parado. Os contadores (outbox, WAL retido, lag, DLT) são lidos a cada segundo.
- **Velocidade** vai até 1/10. Em **Replay**, escolha uma execução anterior e reveja no seu ritmo.
- Acima de 25 bolinhas simultâneas, a seta passa a mostrar só um contador (`×33`).

| Fonte | O que fornece |
|---|---|
| Logs de `pessoa-service` e `cadastro-consumer` | Commit, rollback e desfecho de cada mensagem |
| Tópicos do Kafka, com `assign()` e sem grupo | Publicação, headers e corpo |
| PostgreSQL (role `painel`, só leitura) e API do Kafka | Contadores |
| `docker ps` | Quem está no ar |
| `scripts/comum.sh` | Cenário e passo atual |

Limites: o trecho WAL → Debezium é deduzido da chegada ao Kafka. O histórico fica em memória (5.000 eventos) e some ao reiniciar o painel.

> **Segurança:** o painel monta o socket do Docker, o que equivale a controle total do Docker da máquina, mesmo com `:ro`. Por isso a porta só abre em `127.0.0.1`. Não leve isso para fora de uma POC local. Para ficar sem ele: `docker compose stop painel`. Os cenários funcionam igual.

Se o seu volume do PostgreSQL é anterior ao painel, crie a role uma vez:
`docker compose exec -T postgres psql -U postgres -f /docker-entrypoint-initdb.d/03-painel.sql`

### À mão

```bash
# 1. Caminho feliz
curl -s localhost:8081/pessoas -H 'Content-Type: application/json' \
  -d '{"cpf":"12345678901","nome":"João da Silva","email":"joao@x.com","telefone":"11 99999-0000"}'
curl -s -X PUT localhost:8081/pessoas/<id> -H 'Content-Type: application/json' -d '{"nome":"João Souza"}'
curl -s -X DELETE localhost:8081/pessoas/<id>
docker compose exec postgres psql -U postgres cadastro_db -c 'select * from participante'

# 2. Rollback (funciona também no PUT e no DELETE)
curl -s 'localhost:8081/pessoas?simularFalha=true' -H 'Content-Type: application/json' \
  -d '{"cpf":"99999999999","nome":"Nunca existiu"}'
docker compose exec postgres psql -U postgres pessoa_db -c "select * from pessoa where cpf='99999999999'"

# 3. Consumidor fora do ar
docker compose kill cadastro-consumer && scripts/gerar-carga.sh 10 && docker compose up -d cadastro-consumer

# 4. Duplicidade (com o consumidor parado)
docker compose stop cadastro-consumer
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 \
  --group cadastro-consumer --topic outbox.event.Pessoa --reset-offsets --to-earliest --execute
docker compose start cadastro-consumer

# 5. Mensagem inválida: na Kafka UI, "Produce Message" em outbox.event.Pessoa com qualquer texto

# 7. Debezium parado
docker compose stop connect && scripts/gerar-carga.sh 5
docker compose exec postgres psql -U postgres -c 'select slot_name, active, restart_lsn from pg_replication_slots'
docker compose start connect
```

Para o cenário 6, altere a mesma pessoa várias vezes e filtre pelo id dela na Kafka UI: todas as mensagens estão na mesma partição, em ordem.

## O que esta POC prova

| Garantia | Cenários | Por que funciona |
|---|---|---|
| **Atomicidade na publicação** | 2 | Dado e evento estão na mesma transação, e a decodificação lógica só entrega transações commitadas. Não há escrita dupla (banco e broker) |
| **Entrega pelo menos uma vez** | 3, 7, 8 | O slot retém o WAL até o Debezium confirmar. O consumidor só confirma o offset depois do commit no banco |
| **Idempotência** | 4 | `event_id` é PK e é gravado na mesma transação que o dado. Entrega repetida vira efeito único |
| **Ordem por chave** | 6 | Chave = `aggregate_id`, logo a mesma partição. O retry bloqueante não deixa a próxima mensagem passar na frente |
| **Isolamento de falha** | 5, 8 | Mensagem intraduzível sai do caminho pela DLT; falha de infraestrutura espera |
| **Autonomia entre serviços** | 1, 3, 7 | O produtor não depende de Kafka, e cada usuário só acessa o próprio banco |

### O que ela não prova

- **Entrega exatamente uma vez.** O que existe é entrega repetível com efeito único.
- **Alta disponibilidade.** Há um broker e um PostgreSQL. Failover do banco exige cuidado com o slot.
- **Ordem depois da DLT.** As mensagens seguintes da mesma pessoa continuam. Como `PessoaAlterada` leva o estado completo, o próximo evento corrige o cadastro, mas reprocessar a DLT mais tarde pode aplicar um estado antigo. A proteção seria levar a versão do agregado no evento e ignorar versões menores.

## Decisões que valem entender

**Limpeza da outbox.** Um job apaga as linhas com mais de 1 hora (`OUTBOX_RETENCAO`, `OUTBOX_INTERVALO`), sem consultar o Debezium. É seguro porque ele lê o WAL, não a tabela: o cenário 7 apaga tudo antes de ele voltar e nada se perde. A exceção é o período **antes do primeiro registro do conector**: ainda não há slot, e linha apagada é evento perdido. A publication só inclui `INSERT`, então os deletes nem chegam ao Debezium. Sem isso, o EventRouter também os descartaria. Para ver a limpeza em ação: `OUTBOX_RETENCAO=10s OUTBOX_INTERVALO=5s docker compose up -d pessoa-service`.

**Heartbeat.** O WAL é da instância inteira, mas cada slot só avança com atividade no próprio banco. Sem heartbeat, um produtor ocioso faria o tráfego dos outros bancos acumular WAL. O conector emite `pg_logical_emit_message` a cada 10s, sem precisar de tabela.

**Slot parado enche disco.** Com o Connect fora do ar, o WAL cresce sem limite. Em produção, monitore `pg_replication_slots` e avalie `max_slot_wal_keep_size`, que protege o disco ao custo de invalidar o slot.

**Destino das falhas** (`TratamentoDeErros.java`):

| Falha | Tratamento |
|---|---|
| Tradução ou versão não suportada | DLT imediata: repetir não muda o resultado |
| Banco indisponível | Retry com backoff (até 30s), sem limite |
| Inesperada | 3 retentativas com backoff e depois DLT |

**Versão do evento.** O campo `versao` está no corpo. O produtor emite v1; o consumidor aceita v1 e v2 (contatos em lista). Assim se evolui um contrato: primeiro o consumidor aprende a versão nova, depois o produtor a emite.

**Retenção de `eventos_processados`.** A POC não expurga. Em produção, mantenha por mais tempo que a retenção do tópico.

**Dados pessoais.** Os eventos levam CPF e contato, que ficam no Kafka até a retenção expirar, mesmo após a remoção. Em produção, avalie reduzir o payload ou criptografar por titular.

**Senhas** estão em texto puro por ser uma POC local.

## Fase 2: CDC de tabela e CDC de outbox

`scripts/cenario-9-legado.sh` registra um segundo conector, que lê `legado_db.tb_pes` diretamente, como faríamos com um legado que não podemos alterar. A tradução está em `TradutorLegado.java`; compare com `TradutorEventoPessoa.java`.

| | CDC de outbox | CDC de tabela |
|---|---|---|
| O que chega | Fato de negócio (`PessoaAlterada`) | "Uma linha mudou" (`op`, `before`, `after`) |
| Contrato | Explícito e versionado | O schema físico. Renomear uma coluna mandou a mensagem para a DLT |
| Dono do significado | Produtor | Consumidor: a ACL precisa saber que `st_reg='I'` é exclusão |
| Granularidade | Um evento por operação | Uma mensagem por linha tocada: 3 `UPDATE`s geraram 3 mensagens, mesmo o que não mudou nada |
| Agregado em várias tabelas | Um evento completo | Uma mensagem por tabela, e o consumidor remonta |
| Id do evento | UUID da outbox | Não existe; derivado de LSN + operação + chave |
| Novo snapshot | Só o que restar na outbox | A tabela toda volta com LSN novo: reaplica (upsert), sem deduplicar |
| Exclusão | Evento próprio | `DELETE` com só a PK no `before`, mais um tombstone |
| Mudança no sistema de origem | Precisa gravar na outbox | Nenhuma no código |
| Quando usar | Sistemas que você controla | Legado que não pode mudar, como etapa de transição |

**Conclusão:** o CDC de tabela tira o custo do produtor e o transfere a cada consumidor. Se houver mais de um consumidor do legado, vale ter um único tradutor que publique eventos de domínio em um tópico próprio, para os demais não conhecerem `tb_pes`.

**No Oracle real** mudam o conector (LogMiner ou XStream), a posição (`scn` no lugar de `lsn`) e os pré-requisitos (ARCHIVELOG e supplemental logging). O SCN sozinho não identifica uma mudança, porque várias podem compartilhar o mesmo valor. Reavalie a chave de deduplicação antes de reaproveitar a regra desta POC.

## Versões

Java 25, Spring Boot 4.1.3, PostgreSQL 16.16, Kafka 4.3.2 (KRaft), Debezium 3.7.1.Final e kafbat/kafka-ui 1.5.1. A UI é o fork mantido: a da provectuslabs não publica imagem desde abril de 2024.

## Licença

[MIT](LICENSE)
