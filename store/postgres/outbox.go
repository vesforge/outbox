package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.OutboxStore = (*OutboxStore)(nil)

// OutboxStore implements core.OutboxStore for PostgreSQL.
type OutboxStore struct {
	store *Store
}

// Insert persists a new outbox record using an active transaction from ctx when present.
func (o *OutboxStore) Insert(ctx context.Context, rec core.Record) error {
	headersJSON, err := marshalHeaders(rec.Headers)
	if err != nil {
		return fmt.Errorf("postgres: marshal headers: %w", err)
	}

	payload := rec.Payload
	if payload == nil {
		payload = []byte{}
	}

	var lockedUntil any
	if rec.LockedUntil != nil {
		lockedUntil = rec.LockedUntil.UTC()
	}
	var publishedAt any
	if rec.PublishedAt != nil {
		publishedAt = rec.PublishedAt.UTC()
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (
			id, topic, aggregate_key, payload, headers,
			status, attempts, max_attempts, available_at,
			locked_until, locked_by, last_error, created_at, published_at
		) VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10, $11, $12, $13, $14)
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
		rec.AvailableAt.UTC(),
		lockedUntil,
		rec.LockedBy,
		rec.LastError,
		rec.CreatedAt.UTC(),
		publishedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: %w", core.ErrDuplicateMessageID, err)
		}
		return fmt.Errorf("postgres: insert outbox message: %w", err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	return isUniqueViolationWalk(err)
}

func isUniqueViolationWalk(err error) bool {
	if err == nil {
		return false
	}
	if sc, ok := err.(interface{ SQLState() string }); ok {
		return sc.SQLState() == "23505"
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, sub := range multi.Unwrap() {
			if isUniqueViolationWalk(sub) {
				return true
			}
		}
		return false
	}
	if next := errors.Unwrap(err); next != nil {
		if isUniqueViolationWalk(next) {
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLSTATE 23505") ||
		strings.Contains(msg, "(23505)") ||
		strings.Contains(msg, "duplicate key value violates unique constraint")
}

// ClaimBatch atomically claims up to limit ready records using FOR UPDATE SKIP LOCKED.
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

	tx, err := o.store.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("postgres: begin claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	pendingQuery := fmt.Sprintf(`
		WITH next_batch AS (
			SELECT id
			FROM %s
			WHERE status = 'pending' AND available_at <= $1
			ORDER BY available_at ASC, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE %s AS m
		SET status = 'processing',
		    attempts = m.attempts + 1,
		    locked_by = $3,
		    locked_until = $4
		FROM next_batch
		WHERE m.id = next_batch.id
		RETURNING m.id, m.topic, m.aggregate_key, m.payload, m.headers,
		          m.status, m.attempts, m.max_attempts, m.available_at,
		          m.locked_until, m.locked_by, m.last_error, m.created_at, m.published_at
	`, table, table)

	records, err := claimWithQuery(ctx, tx, pendingQuery, nowUTC, limit, workerID, leaseEnd)
	if err != nil {
		return nil, err
	}

	if remaining := limit - len(records); remaining > 0 {
		args := []any{nowUTC, remaining, workerID, leaseEnd}
		excludeClause := ""
		if len(records) > 0 {
			placeholders := make([]string, len(records))
			for i, rec := range records {
				placeholders[i] = fmt.Sprintf("$%d", len(args)+1)
				args = append(args, rec.ID)
			}
			excludeClause = "AND id NOT IN (" + strings.Join(placeholders, ", ") + ")"
		}
		leaseQuery := fmt.Sprintf(`
			WITH next_batch AS (
				SELECT id
				FROM %s
				WHERE status = 'processing' AND locked_until <= $1 %s
				ORDER BY locked_until ASC, id ASC
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			UPDATE %s AS m
			SET status = 'processing',
			    attempts = m.attempts + 1,
			    locked_by = $3,
			    locked_until = $4
			FROM next_batch
			WHERE m.id = next_batch.id
			RETURNING m.id, m.topic, m.aggregate_key, m.payload, m.headers,
			          m.status, m.attempts, m.max_attempts, m.available_at,
			          m.locked_until, m.locked_by, m.last_error, m.created_at, m.published_at
		`, table, excludeClause, table)

		reclaimed, err := claimWithQuery(ctx, tx, leaseQuery, args...)
		if err != nil {
			return nil, err
		}
		records = append(records, reclaimed...)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("postgres: commit claim tx: %w", err)
	}

	sort.Slice(records, func(i, j int) bool {
		if !records[i].AvailableAt.Equal(records[j].AvailableAt) {
			return records[i].AvailableAt.Before(records[j].AvailableAt)
		}
		return records[i].ID < records[j].ID
	})
	return records, nil
}

func claimWithQuery(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]core.Record, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: claim batch: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var records []core.Record
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan outbox record: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate claimed records: %w", err)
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
		    published_at = $1
		WHERE id = $2 AND status = 'processing' AND locked_by = $3
	`, o.store.tableName("outbox_messages"))

	if _, err := o.store.db.ExecContext(ctx, query, publishedAt.UTC(), id, workerID); err != nil {
		return fmt.Errorf("postgres: mark published: %w", err)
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
			    last_error = $1
			WHERE id = $2 AND status = 'processing' AND locked_by = $3
		`, table)
		if _, err := o.store.db.ExecContext(ctx, query, errMsg, id, workerID); err != nil {
			return fmt.Errorf("postgres: mark dead: %w", err)
		}
		return nil
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'pending',
		    locked_by = '',
		    locked_until = NULL,
		    last_error = $1,
		    available_at = $2
		WHERE id = $3 AND status = 'processing' AND locked_by = $4
	`, table)
	if _, err := o.store.db.ExecContext(ctx, query, errMsg, nextAvailableAt.UTC(), id, workerID); err != nil {
		return fmt.Errorf("postgres: mark failed for retry: %w", err)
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
		WHERE id = $1 AND status = 'processing' AND locked_by = $2 AND locked_until = $3
	`, o.store.tableName("outbox_messages"))

	if _, err := o.store.db.ExecContext(ctx, query, id, workerID, expectedLockedUntil.UTC().Truncate(time.Microsecond)); err != nil {
		return fmt.Errorf("postgres: release pending: %w", err)
	}
	return nil
}

// PruneOutbox deletes up to limit published records older than publishedBefore.
func (o *OutboxStore) PruneOutbox(ctx context.Context, publishedBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := o.store.tableName("outbox_messages")
	query := fmt.Sprintf(`
		WITH doomed AS (
			SELECT id
			FROM %s
			WHERE status = 'published' AND published_at < $1
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM %s AS m
		USING doomed
		WHERE m.id = doomed.id
		  AND m.status = 'published'
		  AND m.published_at < $1
	`, table, table)

	res, err := o.store.db.ExecContext(ctx, query, publishedBefore.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune outbox messages: %w", err)
	}
	return res.RowsAffected()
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

func marshalHeaders(h map[string]string) (string, error) {
	if len(h) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
