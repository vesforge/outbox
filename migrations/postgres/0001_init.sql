CREATE TABLE IF NOT EXISTS outbox_messages (
    id            VARCHAR(64) PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    aggregate_key VARCHAR(255) NOT NULL DEFAULT '',
    payload       BYTEA NOT NULL,
    headers       JSONB NOT NULL DEFAULT '{}'::jsonb,
    status        VARCHAR(32) NOT NULL DEFAULT 'pending',
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_attempts  INTEGER NOT NULL DEFAULT 5,
    available_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until  TIMESTAMPTZ NULL,
    locked_by     VARCHAR(128) NOT NULL DEFAULT '',
    last_error    TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_messages_poll
    ON outbox_messages (status, available_at, id)
    WHERE status IN ('pending', 'processing');

CREATE INDEX IF NOT EXISTS idx_outbox_messages_lease
    ON outbox_messages (locked_until, id)
    WHERE status = 'processing';

CREATE INDEX IF NOT EXISTS idx_outbox_messages_published_at
    ON outbox_messages (published_at)
    WHERE status = 'published';

CREATE TABLE IF NOT EXISTS inbox_messages (
    consumer_group VARCHAR(255) NOT NULL,
    message_id     VARCHAR(255) NOT NULL,
    topic          VARCHAR(255) NOT NULL DEFAULT '',
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (consumer_group, message_id)
);

CREATE INDEX IF NOT EXISTS idx_inbox_messages_expires_at
    ON inbox_messages (expires_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope            VARCHAR(255) NOT NULL,
    idempotency_key  VARCHAR(255) NOT NULL,
    request_hash     CHAR(64) NOT NULL,
    status           VARCHAR(32) NOT NULL,
    response_status  INTEGER NOT NULL DEFAULT 0,
    response_headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    response_body    BYTEA NULL,
    lock_token       VARCHAR(64) NOT NULL DEFAULT '',
    locked_until     TIMESTAMPTZ NOT NULL,
    expires_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);
