CREATE TABLE IF NOT EXISTS outbox_messages (
    id            VARCHAR(64) NOT NULL PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    aggregate_key VARCHAR(255) NOT NULL DEFAULT '',
    payload       LONGBLOB NOT NULL,
    headers       JSON NOT NULL,
    status        VARCHAR(32) NOT NULL DEFAULT 'pending',
    attempts      INT NOT NULL DEFAULT 0,
    max_attempts  INT NOT NULL DEFAULT 5,
    available_at  DATETIME(6) NOT NULL,
    locked_until  DATETIME(6) NULL,
    locked_by     VARCHAR(128) NOT NULL DEFAULT '',
    last_error    TEXT NOT NULL,
    created_at    DATETIME(6) NOT NULL,
    published_at  DATETIME(6) NULL,
    INDEX idx_outbox_messages_poll (status, available_at, id),
    INDEX idx_outbox_messages_lease (status, locked_until, id),
    INDEX idx_outbox_messages_published_at (status, published_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS inbox_messages (
    consumer_group VARCHAR(255) NOT NULL,
    message_id     VARCHAR(255) NOT NULL,
    topic          VARCHAR(255) NOT NULL DEFAULT '',
    processed_at   DATETIME(6) NOT NULL,
    expires_at     DATETIME(6) NOT NULL,
    PRIMARY KEY (consumer_group, message_id),
    INDEX idx_inbox_messages_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope            VARCHAR(255) NOT NULL,
    idempotency_key  VARCHAR(255) NOT NULL,
    request_hash     CHAR(64) NOT NULL,
    status           VARCHAR(32) NOT NULL,
    response_status  INT NOT NULL DEFAULT 0,
    response_headers JSON NOT NULL,
    response_body    LONGBLOB NULL,
    lock_token       VARCHAR(64) NOT NULL DEFAULT '',
    locked_until     DATETIME(6) NOT NULL,
    expires_at       DATETIME(6) NOT NULL,
    PRIMARY KEY (scope, idempotency_key),
    INDEX idx_idempotency_keys_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
