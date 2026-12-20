-- A publication diz ao PostgreSQL o que entra no stream de replicação lógica.
--  * só a outbox: a tabela pessoa nunca sai deste banco;
--  * só INSERT: os DELETEs da limpeza periódica nem chegam ao Debezium.
CREATE PUBLICATION outbox_publication FOR TABLE outbox WITH (publish = 'insert');

-- Usado pelo snapshot inicial do conector. A role é criada em infra/postgres/01-init.sql.
GRANT SELECT ON outbox TO debezium;
