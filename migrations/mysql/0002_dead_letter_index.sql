CREATE INDEX idx_outbox_messages_dead_created_at
    ON outbox_messages (status, created_at, id);
