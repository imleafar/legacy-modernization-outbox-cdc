-- Modelo deste serviço, deliberadamente diferente do pessoa_db.
CREATE TABLE participante (
    id               UUID PRIMARY KEY,            -- identidade própria
    pessoa_origem_id UUID         NOT NULL UNIQUE, -- referência ao agregado do produtor
    documento        VARCHAR(20)  NOT NULL,
    nome_normalizado VARCHAR(200) NOT NULL,       -- maiúsculo, sem acento
    contato          VARCHAR(300) NOT NULL,       -- e-mail e telefone consolidados
    atualizado_em    TIMESTAMPTZ  NOT NULL
);

-- A PK é o que garante a idempotência. Em produção, expurgue por processado_em, com retenção
-- maior que a do tópico: um evento que ainda pode ser relido precisa continuar aqui.
CREATE TABLE eventos_processados (
    event_id      UUID PRIMARY KEY,
    tipo          VARCHAR(100) NOT NULL,
    processado_em TIMESTAMPTZ  NOT NULL DEFAULT now()
);
