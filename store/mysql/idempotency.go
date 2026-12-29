package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/vesforge/outbox/core"
)

const (
	maxAcquireAttempts            = 8
	mysqlCompositeDeleteChunkSize = 250
)

var _ core.IdempotencyStore = (*IdempotencyStore)(nil)

// IdempotencyStore implements core.IdempotencyStore for MySQL 8.0+ / MariaDB 10.6+.
type IdempotencyStore struct {
	store *Store
}

// Acquire claims an idempotency key, reclaiming expired rows/leases when safe.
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
		if isDeadlockError(err) {
			if attempt == maxAcquireAttempts-1 {
				return core.AcquireResult{}, err
			}
			if waitErr := sleepWithContext(ctx, 2*time.Millisecond*time.Duration(attempt+1)); waitErr != nil {
				return core.AcquireResult{}, waitErr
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
		return core.AcquireResult{}, fmt.Errorf("mysql: generate lock token: %w", err)
	}

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s (
			scope, idempotency_key, request_hash, status,
			response_status, response_headers, response_body,
			lock_token, locked_until, expires_at
		) VALUES (?, ?, ?, 'in_progress', 0, '{}', NULL, ?, ?, ?)
	`, table)

	// Run INSERT in autocommit mode so a duplicate key (Error 1062 / SQLSTATE 23000)
	// never acquires a transaction-scoped shared lock before SELECT ... FOR UPDATE.
	_, err = s.store.db.ExecContext(ctx, insertQuery, scope, key, requestHash, lockToken, lockedUTC, expiresUTC)
	if err == nil {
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
	if !isDuplicateKeyError(err) {
		return core.AcquireResult{}, fmt.Errorf("mysql: insert idempotency key: %w", err)
	}

	tx, err := s.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: begin idempotency tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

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
	if !expired && entry.RequestHash != requestHash {
		if err := tx.Commit(); err != nil {
			return core.AcquireResult{}, fmt.Errorf("mysql: commit idempotency mismatch: %w", err)
		}
		return core.AcquireResult{Acquired: false, Entry: entry}, core.ErrIdempotencyPayloadMismatch
	}

	staleLock := entry.Status == core.IdempotencyInProgress && !entry.LockedUntil.After(nowUTC)
	if expired || staleLock {
		reclaimQuery := fmt.Sprintf(`
			UPDATE %s
			SET request_hash = ?,
			    status = 'in_progress',
			    response_status = 0,
			    response_headers = '{}',
			    response_body = NULL,
			    lock_token = ?,
			    locked_until = ?,
			    expires_at = ?
			WHERE scope = ? AND idempotency_key = ?
		`, table)
		if _, err := tx.ExecContext(ctx, reclaimQuery, requestHash, lockToken, lockedUTC, expiresUTC, scope, key); err != nil {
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
				LockToken:   lockToken,
				LockedUntil: lockedUTC,
				ExpiresAt:   expiresUTC,
			},
		}, nil
	}

	if err := tx.Commit(); err != nil {
		return core.AcquireResult{}, fmt.Errorf("mysql: commit idempotency lookup: %w", err)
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
		WHERE scope = ? AND idempotency_key = ? AND status = 'in_progress' AND lock_token = ?
	`, s.store.tableName("idempotency_keys"))

	if _, err := s.store.db.ExecContext(ctx, query, status, headersJSON, body, expiresAt.UTC().Truncate(time.Microsecond), scope, key, lockToken); err != nil {
		return fmt.Errorf("mysql: complete idempotency key: %w", err)
	}
	return nil
}

// Release removes an in-progress idempotency key matching lockToken so clients can retry immediately.
func (s *IdempotencyStore) Release(ctx context.Context, scope, key, lockToken string) error {
	if lockToken == "" {
		return nil
	}
	query := fmt.Sprintf(`DELETE FROM %s WHERE scope = ? AND idempotency_key = ? AND status = 'in_progress' AND lock_token = ?`, s.store.tableName("idempotency_keys"))
	if _, err := s.store.db.ExecContext(ctx, query, scope, key, lockToken); err != nil {
		return fmt.Errorf("mysql: release idempotency key: %w", err)
	}
	return nil
}

// PruneIdempotency deletes up to limit expired idempotency entries.
func (s *IdempotencyStore) PruneIdempotency(ctx context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	table := s.store.tableName("idempotency_keys")
	cutoff := expiredBefore.UTC().Truncate(time.Microsecond)
	selectQuery := fmt.Sprintf(`
		SELECT scope, idempotency_key
		FROM %s
		WHERE expires_at < ?
		ORDER BY expires_at ASC, scope ASC, idempotency_key ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, table)

	var deleted int64
	err := retryDeadlock(ctx, func() error {
		tx, err := s.store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("mysql: begin prune idempotency tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		rows, err := tx.QueryContext(ctx, selectQuery, cutoff, limit)
		if err != nil {
			return fmt.Errorf("mysql: select idempotency rows to prune: %w", err)
		}
		type idemKey struct {
			scope string
			key   string
		}
		var keys []idemKey
		for rows.Next() {
			var k idemKey
			if err := rows.Scan(&k.scope, &k.key); err != nil {
				_ = rows.Close()
				return fmt.Errorf("mysql: scan idempotency row to prune: %w", err)
			}
			keys = append(keys, k)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("mysql: iterate idempotency rows to prune: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("mysql: close idempotency prune rows: %w", err)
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
				args = append(args, k.scope, k.key)
			}
			args = append(args, cutoff)

			delQuery := fmt.Sprintf(`
				DELETE FROM %s
				WHERE (scope, idempotency_key) IN (%s)
				  AND expires_at < ?
			`, table, strings.Join(placeholders, ", "))

			res, err := tx.ExecContext(ctx, delQuery, args...)
			if err != nil {
				return fmt.Errorf("mysql: prune idempotency keys: %w", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("mysql: prune idempotency rows affected: %w", err)
			}
			totalDeleted += affected
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("mysql: commit prune idempotency tx: %w", err)
		}
		deleted = totalDeleted
		return nil
	})
	return deleted, err
}
