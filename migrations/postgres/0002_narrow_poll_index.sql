-- The relayer claims pending rows via idx_outbox_messages_poll; expired leases
-- are served by idx_outbox_messages_lease, so 'processing' rows do not belong
-- in the poll index.
DROP INDEX IF EXISTS idx_outbox_messages_poll;

CREATE INDEX IF NOT EXISTS idx_outbox_messages_poll
    ON outbox_messages (available_at, id)
    WHERE status = 'pending';
