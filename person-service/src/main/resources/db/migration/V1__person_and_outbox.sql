CREATE TABLE person (
    id         UUID PRIMARY KEY,
    document   VARCHAR(11)  NOT NULL UNIQUE,
    name       VARCHAR(200) NOT NULL,
    email      VARCHAR(200),
    phone      VARCHAR(30),
    created_at TIMESTAMPTZ  NOT NULL,
    updated_at TIMESTAMPTZ  NOT NULL,
    version    BIGINT       NOT NULL   -- optimistic lock (@Version)
);

CREATE TABLE outbox (
    id             UUID PRIMARY KEY,      -- event identity: the consumer's idempotency key
    aggregate_type VARCHAR(100) NOT NULL, -- selects the topic
    aggregate_id   VARCHAR(100) NOT NULL, -- becomes the message key (ordering per person)
    type           VARCHAR(100) NOT NULL, -- becomes a header
    payload        JSONB        NOT NULL, -- becomes the message body
    created_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX outbox_created_at_idx ON outbox (created_at);  -- used by the cleanup job
