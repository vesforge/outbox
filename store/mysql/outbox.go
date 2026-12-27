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

var _ core.OutboxStore = (*OutboxStore)(nil)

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
		rec.AvailableAt.UTC(),
		lockedUntil,
		rec.LockedBy,
		rec.LastError,
		rec.CreatedAt.UTC(),
		publishedAt,
	)
	if err != nil {
		return fmt.Errorf("mysql: insert outbox message: %w", err)
	}
	return nil
}

// ClaimBatch atomically claims up to limit ready records inside a transaction using FOR UPDATE SKIP LOCKED.
// It prioritizes ready pending rows first, then reclaims expired processing leases.
func (o *OutboxStore) ClaimBatch(ctx context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]core.Record, error) {
	if limit <= 0 {
		return nil, nil
	}

	// Use READ COMMITTED to disable InnoDB gap locks on secondary-index
	// FOR UPDATE SKIP LOCKED scans and prevent Error 1213 deadlocks.
	tx, err := o.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("mysql: begin claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	nowUTC := now.UTC()
	leaseEnd := nowUTC.Add(leaseDuration)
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

	records, err := selectClaimRows(ctx, tx, pendingQuery, nowUTC, limit)
	if err != nil {
		return nil, err
	}

	if remaining := limit - len(records); remaining > 0 {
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

		reclaimed, err := selectClaimRows(ctx, tx, leaseQuery, nowUTC, remaining)
		if err != nil {
			return nil, err
		}
		records = append(records, reclaimed...)
	}

	if len(records) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("mysql: commit empty claim tx: %w", err)
		}
		return nil, nil
	}

	sort.Slice(records, func(i, j int) bool {
		if !records[i].AvailableAt.Equal(records[j].AvailableAt) {
			return records[i].AvailableAt.Before(records[j].AvailableAt)
		}
		return records[i].ID < records[j].ID
	})

	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)+2)
	args = append(args, workerID, leaseEnd)
	for i := range records {
		placeholders[i] = "?"
		args = append(args, records[i].ID)
		records[i].Status = core.StatusProcessing
		records[i].Attempts++
		records[i].LockedBy = workerID
		until := leaseEnd
		records[i].LockedUntil = &until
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
		return nil, fmt.Errorf("mysql: mark batch processing: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("mysql: commit claim tx: %w", err)
	}
	return records, nil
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

	if _, err := o.store.db.ExecContext(ctx, query, publishedAt.UTC(), id, workerID); err != nil {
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
	if _, err := o.store.db.ExecContext(ctx, query, errMsg, nextAvailableAt.UTC(), id, workerID); err != nil {
		return fmt.Errorf("mysql: mark failed for retry: %w", err)
	}
	return nil
}

// PruneOutbox deletes up to limit published records older than publishedBefore.
func (o *OutboxStore) PruneOutbox(ctx context.Context, publishedBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	query := fmt.Sprintf(`
		DELETE FROM %s
		WHERE status = 'published' AND published_at < ?
		LIMIT ?
	`, o.store.tableName("outbox_messages"))

	res, err := o.store.db.ExecContext(ctx, query, publishedBefore.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("mysql: prune outbox messages: %w", err)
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

func marshalHeaders(h map[string]string) ([]byte, error) {
	if len(h) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(h)
}
