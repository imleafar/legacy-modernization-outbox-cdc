-- This service's own model, deliberately different from person_db.
CREATE TABLE participant (
    id               UUID PRIMARY KEY,             -- its own identity
    source_person_id UUID         NOT NULL UNIQUE, -- reference to the producer's aggregate
    document         VARCHAR(20)  NOT NULL,
    normalized_name  VARCHAR(200) NOT NULL,        -- upper case, no accents
    contact          VARCHAR(300) NOT NULL,        -- e-mail and phone consolidated
    updated_at       TIMESTAMPTZ  NOT NULL
);

-- The PK is what guarantees idempotency. In production, purge by processed_at with a retention
-- longer than the topic's: an event that can still be re-read must still be here.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    type         VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
