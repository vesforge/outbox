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

// RecordIfAbsent inserts (consumerGroup, messageID) using an active transaction from ctx when present,
// or reclaims an existing row whose expires_at <= processedAt.
// It returns true when the row was inserted or reclaimed, or false when an unexpired entry already exists.
func (i *InboxStore) RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	table := i.store.tableName("inbox_messages")
	query := fmt.Sprintf(`
		INSERT INTO %s (consumer_group, message_id, topic, processed_at, expires_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (consumer_group, message_id) DO UPDATE
		    SET topic = EXCLUDED.topic,
		        processed_at = EXCLUDED.processed_at,
		        expires_at = EXCLUDED.expires_at
		    WHERE %s.expires_at <= EXCLUDED.processed_at
	`, table, table)

	res, err := i.store.txOrDB(ctx).ExecContext(ctx, query,
		consumerGroup,
		messageID,
		topic,
		processedAt.UTC().Truncate(time.Microsecond),
		expiresAt.UTC().Truncate(time.Microsecond),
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

// PruneInbox deletes up to limit expired inbox records older than expiredBefore.
func (i *InboxStore) PruneInbox(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := i.store.tableName("inbox_messages")
	query := fmt.Sprintf(`
		WITH doomed AS (
			SELECT consumer_group, message_id
			FROM %s
			WHERE expires_at < $1
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM %s AS m
		USING doomed
		WHERE m.consumer_group = doomed.consumer_group
		  AND m.message_id = doomed.message_id
		  AND m.expires_at < $1
	`, table, table)

	res, err := i.store.db.ExecContext(ctx, query, expiredBefore.UTC().Truncate(time.Microsecond), limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune inbox messages: %w", err)
	}
	return res.RowsAffected()
}
