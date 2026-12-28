package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.InboxStore = (*InboxStore)(nil)

// InboxStore implements core.InboxStore for MySQL 8.0+ / MariaDB 10.6+.
type InboxStore struct {
	store *Store
}

// RecordIfAbsent atomically inserts (consumerGroup, messageID) or reclaims an expired row
// in a single statement so InnoDB acquires an X-lock directly on duplicate keys without
// S->X lock upgrades. LAST_INSERT_ID distinguishes fresh (0), reclaimed (1), and duplicate (2)
// under both clientFoundRows=false and clientFoundRows=true.
// When called inside a caller transaction on a duplicate or expired-reclaim key,
// LAST_INSERT_ID(1)/(2) overwrites the connection's session LAST_INSERT_ID() value.
func (i *InboxStore) RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	table := i.store.tableName("inbox_messages")
	processedUTC := processedAt.UTC().Truncate(time.Microsecond)
	expiresUTC := expiresAt.UTC().Truncate(time.Microsecond)
	exec := i.store.txOrDB(ctx)

	query := fmt.Sprintf(`
		INSERT INTO %s (consumer_group, message_id, topic, processed_at, expires_at)
		VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE
			topic        = IF(expires_at <= ?, ?, topic),
			processed_at = IF(expires_at <= ?, ?, processed_at),
			expires_at   = IF(expires_at <= ?, IF(LAST_INSERT_ID(1), ?, ?), IF(LAST_INSERT_ID(2), expires_at, expires_at))
	`, table)

	args := []any{
		consumerGroup, messageID, topic, processedUTC, expiresUTC,
		processedUTC, topic,
		processedUTC, processedUTC,
		processedUTC, expiresUTC, expiresUTC,
	}

	var inserted bool
	run := func() error {
		res, err := exec.ExecContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("mysql: record inbox message: %w", err)
		}
		lastID, err := res.LastInsertId()
		if err != nil {
			return fmt.Errorf("mysql: inbox last insert id: %w", err)
		}
		// 0 = fresh insert, 1 = expired row reclaimed, 2 = active duplicate.
		inserted = lastID != 2
		return nil
	}

	var err error
	if exec == i.store.db {
		err = retryDeadlock(ctx, run)
	} else {
		err = run()
	}
	if err != nil {
		return false, err
	}
	return inserted, nil
}

// PruneInbox deletes up to limit expired inbox records older than expiredBefore.
func (i *InboxStore) PruneInbox(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := i.store.tableName("inbox_messages")
	cutoff := expiredBefore.UTC().Truncate(time.Microsecond)
	selectQuery := fmt.Sprintf(`
		SELECT consumer_group, message_id
		FROM %s
		WHERE expires_at < ?
		ORDER BY expires_at ASC, consumer_group ASC, message_id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	var deleted int64
	err := retryDeadlock(ctx, func() error {
		tx, err := i.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("mysql: begin prune inbox tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		rows, err := tx.QueryContext(ctx, selectQuery, cutoff, limit)
		if err != nil {
			return fmt.Errorf("mysql: select inbox rows to prune: %w", err)
		}
		type inboxKey struct {
			group string
			msgID string
		}
		var keys []inboxKey
		for rows.Next() {
			var k inboxKey
			if err := rows.Scan(&k.group, &k.msgID); err != nil {
				_ = rows.Close()
				return fmt.Errorf("mysql: scan inbox row to prune: %w", err)
			}
			keys = append(keys, k)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("mysql: iterate inbox rows to prune: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("mysql: close inbox prune rows: %w", err)
		}
		if len(keys) == 0 {
			return tx.Commit()
		}

		var totalDeleted int64
		for start := 0; start < len(keys); start += mysqlCompositeDeleteChunkSize {
			end := min(start+mysqlCompositeDeleteChunkSize, len(keys))
			chunk := keys[start:end]

			placeholders := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)*2+1)
			for idx, k := range chunk {
				placeholders[idx] = "(?, ?)"
				args = append(args, k.group, k.msgID)
			}
			args = append(args, cutoff)

			delQuery := fmt.Sprintf(`
				DELETE FROM %s
				WHERE (consumer_group, message_id) IN (%s)
				  AND expires_at < ?
			`, table, strings.Join(placeholders, ", "))

			res, err := tx.ExecContext(ctx, delQuery, args...)
			if err != nil {
				return fmt.Errorf("mysql: prune inbox messages: %w", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("mysql: prune inbox rows affected: %w", err)
			}
			totalDeleted += affected
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("mysql: commit prune inbox tx: %w", err)
		}
		deleted = totalDeleted
		return nil
	})
	return deleted, err
}
