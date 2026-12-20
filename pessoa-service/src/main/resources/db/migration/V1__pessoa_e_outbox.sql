CREATE TABLE pessoa (
    id            UUID PRIMARY KEY,
    cpf           VARCHAR(11)  NOT NULL UNIQUE,
    nome          VARCHAR(200) NOT NULL,
    email         VARCHAR(200),
    telefone      VARCHAR(30),
    criado_em     TIMESTAMPTZ  NOT NULL,
    atualizado_em TIMESTAMPTZ  NOT NULL,
    versao        BIGINT       NOT NULL   -- lock otimista (@Version)
);

CREATE TABLE outbox (
    id             UUID PRIMARY KEY,      -- identidade do evento: é a chave de idempotência do consumidor
    aggregate_type VARCHAR(100) NOT NULL, -- define o tópico
    aggregate_id   VARCHAR(100) NOT NULL, -- vira a chave da mensagem (ordem por pessoa)
    type           VARCHAR(100) NOT NULL, -- vira header
    payload        JSONB        NOT NULL, -- vira o corpo da mensagem
    created_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX outbox_created_at_idx ON outbox (created_at);  -- usado pela limpeza
