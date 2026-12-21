-- Infrastructure only: roles and databases.
-- Tables belong to the applications and are created by each one's Flyway migrations.

CREATE ROLE person_user   LOGIN PASSWORD 'person';
CREATE ROLE registry_user LOGIN PASSWORD 'registry';
-- REPLICATION allows opening a replication slot. SELECT on the outbox is granted by
-- person-service's Flyway, since it owns the table.
CREATE ROLE debezium      LOGIN REPLICATION PASSWORD 'debezium';

CREATE DATABASE person_db   OWNER person_user;
CREATE DATABASE registry_db OWNER registry_user;

-- By default any role can connect to any database. We close that so the only possible
-- integration between the services is Kafka.
REVOKE CONNECT ON DATABASE person_db   FROM PUBLIC;
REVOKE CONNECT ON DATABASE registry_db FROM PUBLIC;
GRANT  CONNECT ON DATABASE person_db   TO debezium;
