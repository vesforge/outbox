package mysql

import (
	"context"
	"fmt"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.InboxStore = (*InboxStore)(nil)

// InboxStore implements core.InboxStore for MySQL.
type InboxStore struct {
	store *Store
}

// RecordIfAbsent inserts (consumerGroup, messageID) using an active transaction from ctx when present.
// It returns true when the row was inserted, or false when the message was already recorded.
func (i *InboxStore) RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	query := fmt.Sprintf(`
		INSERT IGNORE INTO %s (consumer_group, message_id, topic, processed_at, expires_at)
		VALUES (?, ?, ?, ?, ?)
	`, i.store.tableName("inbox_messages"))

	res, err := i.store.txOrDB(ctx).ExecContext(ctx, query,
		consumerGroup,
		messageID,
		topic,
		processedAt.UTC(),
		expiresAt.UTC(),
	)
	if err != nil {
		return false, fmt.Errorf("mysql: record inbox message: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("mysql: inbox rows affected: %w", err)
	}
	return affected > 0, nil
}

// Prune deletes up to limit expired inbox records older than expiredBefore.
func (i *InboxStore) Prune(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	query := fmt.Sprintf(`
		DELETE FROM %s
		WHERE expires_at < ?
		LIMIT ?
	`, i.store.tableName("inbox_messages"))

	res, err := i.store.db.ExecContext(ctx, query, expiredBefore.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("mysql: prune inbox messages: %w", err)
	}
	return res.RowsAffected()
}
