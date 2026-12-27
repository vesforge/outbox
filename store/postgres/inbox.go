package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.InboxStore = (*InboxStore)(nil)

// InboxStore implements core.InboxStore for PostgreSQL.
type InboxStore struct {
	store *Store
}

// RecordIfAbsent inserts (consumerGroup, messageID) using an active transaction from ctx when present.
// It returns true when the row was inserted, or false when the message was already recorded.
func (i *InboxStore) RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	query := fmt.Sprintf(`
		INSERT INTO %s (consumer_group, message_id, topic, processed_at, expires_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (consumer_group, message_id) DO NOTHING
	`, i.store.tableName("inbox_messages"))

	res, err := i.store.txOrDB(ctx).ExecContext(ctx, query,
		consumerGroup,
		messageID,
		topic,
		processedAt.UTC(),
		expiresAt.UTC(),
	)
	if err != nil {
		return false, fmt.Errorf("postgres: record inbox message: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("postgres: inbox rows affected: %w", err)
	}
	return affected > 0, nil
}

// Prune deletes up to limit expired inbox records older than expiredBefore.
func (i *InboxStore) Prune(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	table := i.store.tableName("inbox_messages")
	query := fmt.Sprintf(`
		WITH doomed AS (
			SELECT consumer_group, message_id
			FROM %s
			WHERE expires_at < $1
			LIMIT $2
		)
		DELETE FROM %s AS m
		USING doomed
		WHERE m.consumer_group = doomed.consumer_group
		  AND m.message_id = doomed.message_id
	`, table, table)

	res, err := i.store.db.ExecContext(ctx, query, expiredBefore.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune inbox messages: %w", err)
	}
	return res.RowsAffected()
}
