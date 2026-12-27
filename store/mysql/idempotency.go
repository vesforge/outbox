package mysql

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/vesforge/outbox/core"
)

var _ core.IdempotencyStore = (*IdempotencyStore)(nil)

// IdempotencyStore implements core.IdempotencyStore for MySQL.
type IdempotencyStore struct {
	store *Store
}

// Acquire claims an idempotency key inside a transaction, reclaiming expired rows/leases when safe.
func (s *IdempotencyStore) Acquire(ctx context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (core.AcquireResult, error) {
	tx, err := s.store.db.BeginTx(ctx, nil)
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: begin idempotency tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	table := s.store.tableName("idempotency_keys")
	nowUTC := now.UTC()
	lockedUTC := lockedUntil.UTC()
	expiresUTC := expiresAt.UTC()

	insertQuery := fmt.Sprintf(`
		INSERT IGNORE INTO %s (
			scope, idempotency_key, request_hash, status,
			response_status, response_headers, response_body,
			locked_until, expires_at
		) VALUES (?, ?, ?, 'in_progress', 0, '{}', NULL, ?, ?)
	`, table)

	res, err := tx.ExecContext(ctx, insertQuery, scope, key, requestHash, lockedUTC, expiresUTC)
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: insert idempotency key: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: idempotency rows affected: %w", err)
	}
	if affected > 0 {
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("mysql: commit idempotency insert: %w", err)
		}
		return core.AcquireResult{
			Acquired: true,
			Entry: core.IdempotencyEntry{
				Scope:       scope,
				Key:         key,
				RequestHash: requestHash,
				Status:      core.IdempotencyInProgress,
				LockedUntil: lockedUTC,
				ExpiresAt:   expiresUTC,
			},
		}, nil
	}

	selectQuery := fmt.Sprintf(`
		SELECT request_hash, status, response_status, response_headers, response_body, locked_until, expires_at
		FROM %s
		WHERE scope = ? AND idempotency_key = ?
		FOR UPDATE
	`, table)

	var (
		entry      core.IdempotencyEntry
		status     string
		headersRaw []byte
	)
	entry.Scope = scope
	entry.Key = key

	err = tx.QueryRowContext(ctx, selectQuery, scope, key).Scan(
		&entry.RequestHash,
		&status,
		&entry.ResponseStatus,
		&headersRaw,
		&entry.ResponseBody,
		&entry.LockedUntil,
		&entry.ExpiresAt,
	)
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: lock existing idempotency key: %w", err)
	}
	entry.Status = core.IdempotencyStatus(status)
	if len(headersRaw) > 0 {
		var hdr http.Header
		if err := json.Unmarshal(headersRaw, &hdr); err != nil {
			return core.AcquireResult{}, fmt.Errorf("mysql: unmarshal response headers: %w", err)
		}
		entry.ResponseHeaders = hdr
	}

	expired := !entry.ExpiresAt.After(nowUTC)
	staleLock := entry.Status == core.IdempotencyInProgress && !entry.LockedUntil.After(nowUTC)
	if expired || staleLock {
		reclaimQuery := fmt.Sprintf(`
			UPDATE %s
			SET request_hash = ?,
			    status = 'in_progress',
			    response_status = 0,
			    response_headers = '{}',
			    response_body = NULL,
			    locked_until = ?,
			    expires_at = ?
			WHERE scope = ? AND idempotency_key = ?
		`, table)
		if _, err := tx.ExecContext(ctx, reclaimQuery, requestHash, lockedUTC, expiresUTC, scope, key); err != nil {
			return core.AcquireResult{}, fmt.Errorf("mysql: reclaim idempotency key: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("mysql: commit idempotency reclaim: %w", err)
		}
		return core.AcquireResult{
			Acquired: true,
			Entry: core.IdempotencyEntry{
				Scope:       scope,
				Key:         key,
				RequestHash: requestHash,
				Status:      core.IdempotencyInProgress,
				LockedUntil: lockedUTC,
				ExpiresAt:   expiresUTC,
			},
		}, nil
	}

	if err := tx.Commit(); err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: commit idempotency lookup: %w", err)
	}

	if entry.RequestHash != requestHash {
		return core.AcquireResult{Acquired: false, Entry: entry}, core.ErrIdempotencyPayloadMismatch
	}
	if entry.Status == core.IdempotencyCompleted {
		return core.AcquireResult{Acquired: false, Entry: entry}, nil
	}
	return core.AcquireResult{Acquired: false, Entry: entry}, core.ErrIdempotencyConflict
}

// Complete stores the final HTTP response for an acquired idempotency key.
func (s *IdempotencyStore) Complete(ctx context.Context, scope, key string, status int, headers http.Header, body []byte, expiresAt time.Time) error {
	headersJSON := []byte("{}")
	if len(headers) > 0 {
		var err error
		headersJSON, err = json.Marshal(headers)
		if err != nil {
			return fmt.Errorf("mysql: marshal response headers: %w", err)
		}
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'completed',
		    response_status = ?,
		    response_headers = ?,
		    response_body = ?,
		    expires_at = ?
		WHERE scope = ? AND idempotency_key = ?
	`, s.store.tableName("idempotency_keys"))

	if _, err := s.store.db.ExecContext(ctx, query, status, headersJSON, body, expiresAt.UTC(), scope, key); err != nil {
		return fmt.Errorf("mysql: complete idempotency key: %w", err)
	}
	return nil
}

// Release removes an in-progress idempotency key so clients can retry immediately.
func (s *IdempotencyStore) Release(ctx context.Context, scope, key string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE scope = ? AND idempotency_key = ?`, s.store.tableName("idempotency_keys"))
	if _, err := s.store.db.ExecContext(ctx, query, scope, key); err != nil {
		return fmt.Errorf("mysql: release idempotency key: %w", err)
	}
	return nil
}

// Prune deletes up to limit expired idempotency entries.
func (s *IdempotencyStore) Prune(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	query := fmt.Sprintf(`
		DELETE FROM %s
		WHERE expires_at < ?
		LIMIT ?
	`, s.store.tableName("idempotency_keys"))

	res, err := s.store.db.ExecContext(ctx, query, expiredBefore.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("mysql: prune idempotency keys: %w", err)
	}
	return res.RowsAffected()
}
