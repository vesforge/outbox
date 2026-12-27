package mysql

import (
	"context"
	"fmt"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.InboxStore = (*InboxStore)(nil)

// InboxStore implements core.InboxStore for MySQL 8.0+ / MariaDB 10.6+.
type InboxStore struct {
	store *Store
}

// RecordIfAbsent inserts (consumerGroup, messageID) using an active transaction from ctx when present,
// or atomically reclaims an existing row whose expires_at <= processedAt in a single statement.
// Using ON DUPLICATE KEY UPDATE avoids the InnoDB S->X lock upgrade deadlock (Error 1213) that can
// occur with a separate INSERT followed by UPDATE.
//
// Bound parameters are used instead of the deprecated VALUES(col) syntax. The expires_at assignment
// is kept last so MySQL's left-to-right SET evaluation compares against the previous expires_at value.
//
// Assumes the default clientFoundRows=false behavior (go-sql-driver/mysql default), where
// RowsAffected returns 1 for a fresh insert, 2 for an expired reclaim, and 0 for an active duplicate.
func (i *InboxStore) RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	table := i.store.tableName("inbox_messages")
	processedUTC := processedAt.UTC()
	expiresUTC := expiresAt.UTC()
	exec := i.store.txOrDB(ctx)

	query := fmt.Sprintf(`
		INSERT INTO %s (consumer_group, message_id, topic, processed_at, expires_at)
		VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE
			topic = IF(expires_at <= ?, ?, topic),
			processed_at = IF(expires_at <= ?, ?, processed_at),
			expires_at = IF(expires_at <= ?, ?, expires_at)
	`, table)

	res, err := exec.ExecContext(ctx, query,
		consumerGroup,
		messageID,
		topic,
		processedUTC,
		expiresUTC,
		processedUTC,
		topic,
		processedUTC,
		processedUTC,
		processedUTC,
		expiresUTC,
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

// PruneInbox deletes up to limit expired inbox records older than expiredBefore.
func (i *InboxStore) PruneInbox(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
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
