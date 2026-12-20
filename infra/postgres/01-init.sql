-- Infraestrutura apenas: roles e databases.
-- As tabelas pertencem às aplicações e são criadas pelo Flyway de cada uma.

CREATE ROLE pessoa_user   LOGIN PASSWORD 'pessoa';
CREATE ROLE cadastro_user LOGIN PASSWORD 'cadastro';
-- REPLICATION permite abrir um replication slot. O SELECT na outbox é dado pelo
-- Flyway do pessoa-service, que é o dono da tabela.
CREATE ROLE debezium      LOGIN REPLICATION PASSWORD 'debezium';

CREATE DATABASE pessoa_db   OWNER pessoa_user;
CREATE DATABASE cadastro_db OWNER cadastro_user;

-- Por padrão qualquer role conecta em qualquer database. Fechamos isso para que a
-- única integração possível entre os serviços seja o Kafka.
REVOKE CONNECT ON DATABASE pessoa_db   FROM PUBLIC;
REVOKE CONNECT ON DATABASE cadastro_db FROM PUBLIC;
GRANT  CONNECT ON DATABASE pessoa_db   TO debezium;
