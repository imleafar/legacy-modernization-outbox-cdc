-- Fase 2: simula um banco legado (papel do Oracle). Aqui não há Flyway nem outbox de propósito:
-- a premissa é que ninguém pode mudar a aplicação que grava nesta tabela.
CREATE ROLE legado_user LOGIN PASSWORD 'legado';
CREATE DATABASE legado_db OWNER legado_user;
REVOKE CONNECT ON DATABASE legado_db FROM PUBLIC;
GRANT  CONNECT ON DATABASE legado_db TO debezium;

\connect legado_db
SET ROLE legado_user;

CREATE TABLE tb_pes (
    cd_pes INTEGER PRIMARY KEY,
    nr_doc VARCHAR(14),
    nm_pes VARCHAR(60),
    ds_eml VARCHAR(80),
    nr_ddd VARCHAR(3),
    nr_tel VARCHAR(10),
    st_reg CHAR(1) NOT NULL DEFAULT 'A'   -- A = ativo, I = inativo (exclusão lógica)
);

-- REPLICA IDENTITY padrão: em um DELETE, o "before" traz só a chave primária.
CREATE PUBLICATION legado_publication FOR TABLE tb_pes;
GRANT SELECT ON tb_pes TO debezium;
