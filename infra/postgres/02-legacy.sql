-- Phase 2: simulates a legacy database (standing in for Oracle). There is deliberately no Flyway
-- and no outbox here: the premise is that nobody can change the application writing to this table.
CREATE ROLE legacy_user LOGIN PASSWORD 'legacy';
CREATE DATABASE legacy_db OWNER legacy_user;
REVOKE CONNECT ON DATABASE legacy_db FROM PUBLIC;
GRANT  CONNECT ON DATABASE legacy_db TO debezium;

\connect legacy_db
SET ROLE legacy_user;

-- Cryptic column names on purpose: this is what legacy schemas usually look like.
CREATE TABLE tb_pes (
    cd_pes INTEGER PRIMARY KEY,           -- person code
    nr_doc VARCHAR(14),                   -- document number
    nm_pes VARCHAR(60),                   -- person name
    ds_eml VARCHAR(80),                   -- e-mail
    nr_ddd VARCHAR(3),                    -- phone area code
    nr_tel VARCHAR(10),                   -- phone number
    st_reg CHAR(1) NOT NULL DEFAULT 'A'   -- A = active, I = inactive (soft delete)
);

-- Default REPLICA IDENTITY: on a DELETE, "before" carries only the primary key.
CREATE PUBLICATION legacy_publication FOR TABLE tb_pes;
GRANT SELECT ON tb_pes TO debezium;
