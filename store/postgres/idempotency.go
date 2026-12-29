package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/vesforge/outbox/core"
)

const maxAcquireAttempts = 8

var _ core.IdempotencyStore = (*IdempotencyStore)(nil)

// IdempotencyStore implements core.IdempotencyStore for PostgreSQL.
type IdempotencyStore struct {
	store *Store
}

// Acquire claims an idempotency key inside a transaction, reclaiming expired rows/leases when safe.
func (s *IdempotencyStore) Acquire(ctx context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (core.AcquireResult, error) {
	table := s.store.tableName("idempotency_keys")
	nowUTC := now.UTC().Truncate(time.Microsecond)
	lockedUTC := lockedUntil.UTC().Truncate(time.Microsecond)
	expiresUTC := expiresAt.UTC().Truncate(time.Microsecond)

	var (
		res core.AcquireResult
		err error
	)
	for attempt := 0; attempt < maxAcquireAttempts; attempt++ {
		res, err = s.acquireAttempt(ctx, table, scope, key, requestHash, nowUTC, lockedUTC, expiresUTC)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, sql.ErrNoRows) {
			if attempt == maxAcquireAttempts-1 {
				return core.AcquireResult{}, err
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return core.AcquireResult{}, ctxErr
			}
			continue
		}
		return res, err
	}
	return res, err
}

func (s *IdempotencyStore) acquireAttempt(ctx context.Context, table, scope, key, requestHash string, nowUTC, lockedUTC, expiresUTC time.Time) (core.AcquireResult, error) {
	lockToken, err := core.GenerateLockToken()
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("postgres: generate lock token: %w", err)
	}

	tx, err := s.store.db.BeginTx(ctx, nil)
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("postgres: begin idempotency tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s (
			scope, idempotency_key, request_hash, status,
			response_status, response_headers, response_body,
			lock_token, locked_until, expires_at
		) VALUES ($1, $2, $3, 'in_progress', 0, '{}'::jsonb, NULL, $4, $5, $6)
		ON CONFLICT (scope, idempotency_key) DO NOTHING
	`, table)

	res, err := tx.ExecContext(ctx, insertQuery, scope, key, requestHash, lockToken, lockedUTC, expiresUTC)
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("postgres: insert idempotency key: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("postgres: idempotency rows affected: %w", err)
	}
	if affected > 0 {
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("postgres: commit idempotency insert: %w", err)
		}
		return core.AcquireResult{
			Acquired: true,
			Entry: core.IdempotencyEntry{
				Scope:       scope,
				Key:         key,
				RequestHash: requestHash,
				Status:      core.IdempotencyInProgress,
				LockToken:   lockToken,
				LockedUntil: lockedUTC,
				ExpiresAt:   expiresUTC,
			},
		}, nil
	}

	selectQuery := fmt.Sprintf(`
		SELECT request_hash, status, response_status, response_headers, response_body, locked_until, expires_at
		FROM %s
		WHERE scope = $1 AND idempotency_key = $2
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
		return core.AcquireResult{}, fmt.Errorf("postgres: lock existing idempotency key: %w", err)
	}
	entry.Status = core.IdempotencyStatus(status)
	if len(headersRaw) > 0 {
		var hdr http.Header
		if err := json.Unmarshal(headersRaw, &hdr); err != nil {
			return core.AcquireResult{}, fmt.Errorf("postgres: unmarshal response headers: %w", err)
		}
		entry.ResponseHeaders = hdr
	}

	entry.LockedUntil = entry.LockedUntil.UTC()
	entry.ExpiresAt = entry.ExpiresAt.UTC()

	expired := !entry.ExpiresAt.After(nowUTC)
	if !expired && entry.RequestHash != requestHash {
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("postgres: commit idempotency mismatch: %w", err)
		}
		return core.AcquireResult{Acquired: false, Entry: entry}, core.ErrIdempotencyPayloadMismatch
	}

	staleLock := entry.Status == core.IdempotencyInProgress && !entry.LockedUntil.After(nowUTC)
	if expired || staleLock {
		reclaimQuery := fmt.Sprintf(`
			UPDATE %s
			SET request_hash = $1,
			    status = 'in_progress',
			    response_status = 0,
			    response_headers = '{}'::jsonb,
			    response_body = NULL,
			    lock_token = $2,
			    locked_until = $3,
			    expires_at = $4
			WHERE scope = $5 AND idempotency_key = $6
		`, table)
		if _, err := tx.ExecContext(ctx, reclaimQuery, requestHash, lockToken, lockedUTC, expiresUTC, scope, key); err != nil {
			return core.AcquireResult{}, fmt.Errorf("postgres: reclaim idempotency key: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("postgres: commit idempotency reclaim: %w", err)
		}
		return core.AcquireResult{
			Acquired: true,
			Entry: core.IdempotencyEntry{
				Scope:       scope,
				Key:         key,
				RequestHash: requestHash,
				Status:      core.IdempotencyInProgress,
				LockToken:   lockToken,
				LockedUntil: lockedUTC,
				ExpiresAt:   expiresUTC,
			},
		}, nil
	}

	if err := tx.Commit(); err != nil {
		return core.AcquireResult{}, fmt.Errorf("postgres: commit idempotency lookup: %w", err)
	}

	if entry.Status == core.IdempotencyCompleted {
		return core.AcquireResult{Acquired: false, Entry: entry}, nil
	}
	return core.AcquireResult{Acquired: false, Entry: entry}, core.ErrIdempotencyConflict
}

// Complete stores the final HTTP response for an acquired idempotency key matching lockToken.
func (s *IdempotencyStore) Complete(ctx context.Context, scope, key, lockToken string, status int, headers http.Header, body []byte, expiresAt time.Time) error {
	if lockToken == "" {
		return nil
	}
	headersJSON := "{}"
	if len(headers) > 0 {
		b, err := json.Marshal(headers)
		if err != nil {
			return fmt.Errorf("postgres: marshal response headers: %w", err)
		}
		headersJSON = string(b)
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = 'completed',
		    response_status = $1,
		    response_headers = $2::jsonb,
		    response_body = $3,
		    expires_at = $4
		WHERE scope = $5 AND idempotency_key = $6 AND status = 'in_progress' AND lock_token = $7
	`, s.store.tableName("idempotency_keys"))

	if _, err := s.store.db.ExecContext(ctx, query, status, headersJSON, body, expiresAt.UTC().Truncate(time.Microsecond), scope, key, lockToken); err != nil {
		return fmt.Errorf("postgres: complete idempotency key: %w", err)
	}
	return nil
}

// Release removes an in-progress idempotency key matching lockToken so clients can retry immediately.
func (s *IdempotencyStore) Release(ctx context.Context, scope, key, lockToken string) error {
	if lockToken == "" {
		return nil
	}
	query := fmt.Sprintf(`DELETE FROM %s WHERE scope = $1 AND idempotency_key = $2 AND status = 'in_progress' AND lock_token = $3`, s.store.tableName("idempotency_keys"))
	if _, err := s.store.db.ExecContext(ctx, query, scope, key, lockToken); err != nil {
		return fmt.Errorf("postgres: release idempotency key: %w", err)
	}
	return nil
}

// PruneIdempotency deletes up to limit expired idempotency entries.
func (s *IdempotencyStore) PruneIdempotency(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := s.store.tableName("idempotency_keys")
	query := fmt.Sprintf(`
		WITH doomed AS (
			SELECT scope, idempotency_key
			FROM %s
			WHERE expires_at < $1
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM %s AS k
		USING doomed
		WHERE k.scope = doomed.scope
		  AND k.idempotency_key = doomed.idempotency_key
		  AND k.expires_at < $1
	`, table, table)

	res, err := s.store.db.ExecContext(ctx, query, expiredBefore.UTC().Truncate(time.Microsecond), limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune idempotency keys: %w", err)
	}
	return res.RowsAffected()
}
