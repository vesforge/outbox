CREATE INDEX IF NOT EXISTS idx_outbox_messages_dead_created_at
    ON outbox_messages (created_at, id)
    WHERE status = 'dead';
