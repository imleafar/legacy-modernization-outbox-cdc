-- The publication tells PostgreSQL what goes into the logical replication stream.
--  * outbox only: the person table never leaves this database;
--  * INSERT only: the DELETEs from the periodic cleanup never even reach Debezium.
CREATE PUBLICATION outbox_publication FOR TABLE outbox WITH (publish = 'insert');

-- Used by the connector's initial snapshot. The role is created in infra/postgres/01-init.sql.
GRANT SELECT ON outbox TO debezium;
