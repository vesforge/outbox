package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/vesforge/outbox/core"
)

var (
	_ core.OutboxStore           = (*OutboxStore)(nil)
	_ core.OutboxFencedStore     = (*OutboxStore)(nil)
	_ core.OutboxReleaseStore    = (*OutboxStore)(nil)
	_ core.OutboxDeadLetterStore = (*OutboxStore)(nil)
)

const mysqlDeleteChunkSize = 500

// OutboxStore implements core.OutboxStore for MySQL 8.0+ / MariaDB 10.6+.
type OutboxStore struct {
	store *Store
}

// Insert persists a new outbox record using an active transaction from ctx when present.
func (o *OutboxStore) Insert(ctx context.Context, rec core.Record) error {
	headersJSON, err := marshalHeaders(rec.Headers)
	if err != nil {
		return fmt.Errorf("mysql: marshal headers: %w", err)
	}

	payload := rec.Payload
	if payload == nil {
		payload = []byte{}
	}

	var lockedUntil any
	if rec.LockedUntil != nil {
		lockedUntil = rec.LockedUntil.UTC().Truncate(time.Microsecond)
	}
	var publishedAt any
	if rec.PublishedAt != nil {
		publishedAt = rec.PublishedAt.UTC().Truncate(time.Microsecond)
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (
			id, topic, aggregate_key, payload, headers,
			status, attempts, max_attempts, available_at,
			locked_until, locked_by, last_error, created_at, published_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, o.store.tableName("outbox_messages"))

	_, err = o.store.txOrDB(ctx).ExecContext(ctx, query,
		rec.ID,
		rec.Topic,
		rec.AggregateKey,
		payload,
		headersJSON,
		string(rec.Status),
		rec.Attempts,
		rec.MaxAttempts,
		rec.AvailableAt.UTC().Truncate(time.Microsecond),
		lockedUntil,
		rec.LockedBy,
		rec.LastError,
		rec.CreatedAt.UTC().Truncate(time.Microsecond),
		publishedAt,
	)
	if err != nil {
		if isDuplicateKeyError(err) {
			return fmt.Errorf("%w: %w", core.ErrDuplicateMessageID, err)
		}
		return fmt.Errorf("mysql: insert outbox message: %w", err)
	}
	return nil
}

// ClaimBatch atomically claims up to limit ready records inside a transaction using FOR UPDATE SKIP LOCKED.
// It prioritizes ready pending rows first, then reclaims expired processing leases.
func (o *OutboxStore) ClaimBatch(ctx context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]core.Record, error) {
	if workerID == "" {
		return nil, core.ErrEmptyWorkerID
	}
	if limit <= 0 {
		return nil, nil
	}

	nowUTC := now.UTC().Truncate(time.Microsecond)
	leaseEnd := nowUTC.Add(leaseDuration).Truncate(time.Microsecond)
	table := o.store.tableName("outbox_messages")

	pendingQuery := fmt.Sprintf(`
		SELECT id, topic, aggregate_key, payload, headers,
		       status, attempts, max_attempts, available_at,
		       locked_until, locked_by, last_error, created_at, published_at
		FROM %s
		WHERE status = 'pending' AND available_at <= ?
		ORDER BY available_at ASC, id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	leaseQuery := fmt.Sprintf(`
		SELECT id, topic, aggregate_key, payload, headers,
		       status, attempts, max_attempts, available_at,
		       locked_until, locked_by, last_error, created_at, published_at
		FROM %s
		WHERE status = 'processing' AND locked_until <= ?
		ORDER BY locked_until ASC, id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	var claimed []core.Record
	err := retryDeadlock(ctx, func() error {
		// Use READ COMMITTED to disable InnoDB gap locks on secondary-index
		// FOR UPDATE SKIP LOCKED scans and prevent Error 1213 deadlocks.
		tx, err := o.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("mysql: begin claim tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		records, err := selectClaimRows(ctx, tx, pendingQuery, nowUTC, limit)
		if err != nil {
			return err
		}

		if remaining := limit - len(records); remaining > 0 {
			reclaimed, err := selectClaimRows(ctx, tx, leaseQuery, nowUTC, remaining)
			if err != nil {
				return err
			}
			records = append(records, reclaimed...)
		}

		if len(records) == 0 {
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("mysql: commit empty claim tx: %w", err)
			}
			claimed = nil
			return nil
		}

		sort.Slice(records, func(i, j int) bool {
			if !records[i].AvailableAt.Equal(records[j].AvailableAt) {
				return records[i].AvailableAt.Before(records[j].AvailableAt)
			}
			return records[i].ID < records[j].ID
		})

		for i := range records {
			records[i].Status = core.StatusProcessing
			records[i].Attempts++
			records[i].LockedBy = workerID
			until := leaseEnd
			records[i].LockedUntil = &until
		}

		for start := 0; start < len(records); start += mysqlDeleteChunkSize {
			end := min(start+mysqlDeleteChunkSize, len(records))
			placeholders := make([]string, 0, end-start)
			args := make([]any, 0, end-start+2)
			args = append(args, workerID, leaseEnd)
			for _, rec := range records[start:end] {
				placeholders = append(placeholders, "?")
				args = append(args, rec.ID)
			}
			updateQuery := fmt.Sprintf(`
				UPDATE %s
				SET status = 'processing',
				    attempts = attempts + 1,
				    locked_by = ?,
				    locked_until = ?
				WHERE id IN (%s)
			`, table, strings.Join(placeholders, ", "))

			if _, err := tx.ExecContext(ctx, updateQuery, args...); err != nil {
				return fmt.Errorf("mysql: mark batch processing: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("mysql: commit claim tx: %w", err)
		}
		claimed = records
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func selectClaimRows(ctx context.Context, tx *sql.Tx, query string, nowUTC time.Time, limit int) ([]core.Record, error) {
	rows, err := tx.QueryContext(ctx, query, nowUTC, limit)
	if err != nil {
		return nil, fmt.Errorf("mysql: select claim batch: %w", err)
	}

	var records []core.Record
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("mysql: scan outbox record: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("mysql: iterate claimed records: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("mysql: close claim rows: %w", err)
	}
	return records, nil
}

// MarkPublished transitions a leased record to StatusPublished.
func (o *OutboxStore) MarkPublished(ctx context.Context, id, workerID string, publishedAt time.Time) error {
	if workerID == "" {
		return core.ErrEmptyWorkerID
	}
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'published',
		    locked_by = '',
		    locked_until = NULL,
		    last_error = '',
		    published_at = ?
		WHERE id = ? AND status = 'processing' AND locked_by = ?
	`, o.store.tableName("outbox_messages"))

	if _, err := o.store.db.ExecContext(ctx, query, publishedAt.UTC().Truncate(time.Microsecond), id, workerID); err != nil {
		return fmt.Errorf("mysql: mark published: %w", err)
	}
	return nil
}

// MarkFailed records a delivery error and either schedules a retry or transitions the record to StatusDead.
func (o *OutboxStore) MarkFailed(ctx context.Context, id, workerID, errMsg string, nextAvailableAt time.Time, dead bool) error {
	if workerID == "" {
		return core.ErrEmptyWorkerID
	}
	table := o.store.tableName("outbox_messages")
	if dead {
		query := fmt.Sprintf(`
			UPDATE %s
			SET status = 'dead',
			    locked_by = '',
			    locked_until = NULL,
			    last_error = ?
			WHERE id = ? AND status = 'processing' AND locked_by = ?
		`, table)
		if _, err := o.store.db.ExecContext(ctx, query, errMsg, id, workerID); err != nil {
			return fmt.Errorf("mysql: mark dead: %w", err)
		}
		return nil
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'pending',
		    locked_by = '',
		    locked_until = NULL,
		    last_error = ?,
		    available_at = ?
		WHERE id = ? AND status = 'processing' AND locked_by = ?
	`, table)
	if _, err := o.store.db.ExecContext(ctx, query, errMsg, nextAvailableAt.UTC().Truncate(time.Microsecond), id, workerID); err != nil {
		return fmt.Errorf("mysql: mark failed for retry: %w", err)
	}
	return nil
}

// MarkPublishedFenced transitions a leased record to StatusPublished when locked_until matches expectedLockedUntil.
func (o *OutboxStore) MarkPublishedFenced(ctx context.Context, id, workerID string, expectedLockedUntil, publishedAt time.Time) error {
	if workerID == "" {
		return core.ErrEmptyWorkerID
	}
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'published',
		    locked_by = '',
		    locked_until = NULL,
		    last_error = '',
		    published_at = ?
		WHERE id = ? AND status = 'processing' AND locked_by = ? AND locked_until = ?
	`, o.store.tableName("outbox_messages"))

	if _, err := o.store.db.ExecContext(ctx, query,
		publishedAt.UTC().Truncate(time.Microsecond),
		id,
		workerID,
		expectedLockedUntil.UTC().Truncate(time.Microsecond),
	); err != nil {
		return fmt.Errorf("mysql: mark published fenced: %w", err)
	}
	return nil
}

// MarkFailedFenced records a delivery error when locked_until matches expectedLockedUntil.
func (o *OutboxStore) MarkFailedFenced(ctx context.Context, id, workerID, errMsg string, expectedLockedUntil, nextAvailableAt time.Time, dead bool) error {
	if workerID == "" {
		return core.ErrEmptyWorkerID
	}
	table := o.store.tableName("outbox_messages")
	expectedUTC := expectedLockedUntil.UTC().Truncate(time.Microsecond)
	if dead {
		query := fmt.Sprintf(`
			UPDATE %s
			SET status = 'dead',
			    locked_by = '',
			    locked_until = NULL,
			    last_error = ?
			WHERE id = ? AND status = 'processing' AND locked_by = ? AND locked_until = ?
		`, table)
		if _, err := o.store.db.ExecContext(ctx, query, errMsg, id, workerID, expectedUTC); err != nil {
			return fmt.Errorf("mysql: mark dead fenced: %w", err)
		}
		return nil
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'pending',
		    locked_by = '',
		    locked_until = NULL,
		    last_error = ?,
		    available_at = ?
		WHERE id = ? AND status = 'processing' AND locked_by = ? AND locked_until = ?
	`, table)
	if _, err := o.store.db.ExecContext(ctx, query, errMsg, nextAvailableAt.UTC().Truncate(time.Microsecond), id, workerID, expectedUTC); err != nil {
		return fmt.Errorf("mysql: mark failed fenced: %w", err)
	}
	return nil
}

// ReleasePending returns a claimed-but-unattempted record to pending without burning an attempt.
// It preserves available_at and fences the release on expectedLockedUntil.
func (o *OutboxStore) ReleasePending(ctx context.Context, id, workerID string, expectedLockedUntil time.Time) error {
	if workerID == "" {
		return core.ErrEmptyWorkerID
	}
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'pending',
		    attempts = GREATEST(attempts - 1, 0),
		    locked_by = '',
		    locked_until = NULL
		WHERE id = ? AND status = 'processing' AND locked_by = ? AND locked_until = ?
	`, o.store.tableName("outbox_messages"))

	if _, err := o.store.db.ExecContext(ctx, query, id, workerID, expectedLockedUntil.UTC().Truncate(time.Microsecond)); err != nil {
		return fmt.Errorf("mysql: release pending: %w", err)
	}
	return nil
}

// PruneOutbox deletes up to limit published records older than publishedBefore.
func (o *OutboxStore) PruneOutbox(ctx context.Context, publishedBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := o.store.tableName("outbox_messages")
	cutoff := publishedBefore.UTC().Truncate(time.Microsecond)
	selectQuery := fmt.Sprintf(`
		SELECT id
		FROM %s
		WHERE status = 'published' AND published_at < ?
		ORDER BY published_at ASC, id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	var deleted int64
	err := retryDeadlock(ctx, func() error {
		tx, err := o.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("mysql: begin prune outbox tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		rows, err := tx.QueryContext(ctx, selectQuery, cutoff, limit)
		if err != nil {
			return fmt.Errorf("mysql: select outbox rows to prune: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("mysql: scan outbox id to prune: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("mysql: iterate outbox ids to prune: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("mysql: close outbox prune rows: %w", err)
		}
		if len(ids) == 0 {
			return tx.Commit()
		}

		var totalDeleted int64
		for start := 0; start < len(ids); start += mysqlDeleteChunkSize {
			end := min(start+mysqlDeleteChunkSize, len(ids))
			chunk := ids[start:end]

			placeholders := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)+1)
			for i, id := range chunk {
				placeholders[i] = "?"
				args = append(args, id)
			}
			args = append(args, cutoff)

			delQuery := fmt.Sprintf(`
				DELETE FROM %s
				WHERE id IN (%s)
				  AND status = 'published'
				  AND published_at < ?
			`, table, strings.Join(placeholders, ", "))

			res, err := tx.ExecContext(ctx, delQuery, args...)
			if err != nil {
				return fmt.Errorf("mysql: prune outbox messages: %w", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("mysql: prune outbox rows affected: %w", err)
			}
			totalDeleted += affected
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("mysql: commit prune outbox tx: %w", err)
		}
		deleted = totalDeleted
		return nil
	})
	return deleted, err
}

func scanRecord(rows *sql.Rows) (core.Record, error) {
	var (
		rec         core.Record
		headersRaw  []byte
		status      string
		lockedUntil sql.NullTime
		publishedAt sql.NullTime
	)
	err := rows.Scan(
		&rec.ID,
		&rec.Topic,
		&rec.AggregateKey,
		&rec.Payload,
		&headersRaw,
		&status,
		&rec.Attempts,
		&rec.MaxAttempts,
		&rec.AvailableAt,
		&lockedUntil,
		&rec.LockedBy,
		&rec.LastError,
		&rec.CreatedAt,
		&publishedAt,
	)
	if err != nil {
		return core.Record{}, err
	}
	rec.Status = core.Status(status)
	if len(headersRaw) > 0 {
		if err := json.Unmarshal(headersRaw, &rec.Headers); err != nil {
			return core.Record{}, fmt.Errorf("unmarshal headers: %w", err)
		}
	}
	if lockedUntil.Valid {
		t := lockedUntil.Time
		rec.LockedUntil = &t
	}
	if publishedAt.Valid {
		t := publishedAt.Time
		rec.PublishedAt = &t
	}
	return rec, nil
}

func marshalHeaders(h map[string]string) ([]byte, error) {
	if len(h) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(h)
}

// RequeueDead moves a dead record back to pending with attempts reset.
func (o *OutboxStore) RequeueDead(ctx context.Context, id string, availableAt time.Time) error {
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'pending',
		    attempts = 0,
		    available_at = ?,
		    locked_by = '',
		    locked_until = NULL
		WHERE id = ? AND status = 'dead'
	`, o.store.tableName("outbox_messages"))

	res, err := o.store.db.ExecContext(ctx, query, availableAt.UTC().Truncate(time.Microsecond), id)
	if err != nil {
		return fmt.Errorf("mysql: requeue dead: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("mysql: requeue dead rows affected: %w", err)
	}
	if n == 0 {
		return core.ErrRecordNotFound
	}
	return nil
}

// PruneDead deletes up to limit dead records created before createdBefore
// using READ COMMITTED + FOR UPDATE SKIP LOCKED and chunked DELETEs.
func (o *OutboxStore) PruneDead(ctx context.Context, createdBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := o.store.tableName("outbox_messages")
	cutoff := createdBefore.UTC().Truncate(time.Microsecond)
	selectQuery := fmt.Sprintf(`
		SELECT id
		FROM %s
		WHERE status = 'dead' AND created_at < ?
		ORDER BY created_at ASC, id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	var deleted int64
	err := retryDeadlock(ctx, func() error {
		tx, err := o.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("mysql: begin prune dead tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		rows, err := tx.QueryContext(ctx, selectQuery, cutoff, limit)
		if err != nil {
			return fmt.Errorf("mysql: select dead rows to prune: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("mysql: scan dead id to prune: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("mysql: iterate dead ids to prune: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("mysql: close dead prune rows: %w", err)
		}
		if len(ids) == 0 {
			return tx.Commit()
		}

		var totalDeleted int64
		for start := 0; start < len(ids); start += mysqlDeleteChunkSize {
			end := min(start+mysqlDeleteChunkSize, len(ids))
			chunk := ids[start:end]

			placeholders := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)+1)
			for i, id := range chunk {
				placeholders[i] = "?"
				args = append(args, id)
			}
			args = append(args, cutoff)

			delQuery := fmt.Sprintf(`
				DELETE FROM %s
				WHERE id IN (%s)
				  AND status = 'dead'
				  AND created_at < ?
			`, table, strings.Join(placeholders, ", "))

			res, err := tx.ExecContext(ctx, delQuery, args...)
			if err != nil {
				return fmt.Errorf("mysql: prune dead: %w", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("mysql: prune dead rows affected: %w", err)
			}
			totalDeleted += affected
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("mysql: commit prune dead tx: %w", err)
		}
		deleted = totalDeleted
		return nil
	})
	return deleted, err
}
