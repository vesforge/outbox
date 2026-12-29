package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"time"
)

// DefaultPruneLimit is applied by stores when a prune limit <= 0 is provided.
const DefaultPruneLimit = 1000

// GenerateLockToken returns a random 32-hex-character fencing token for idempotency locks.
func GenerateLockToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// Clock supplies the current time for scheduling, leases, and expiration.
type Clock interface {
	Now() time.Time
}

// RealClock returns wall-clock UTC time.
type RealClock struct{}

// Now returns the current UTC wall-clock time.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// OutboxStore persists and leases outbox records.
type OutboxStore interface {
	Insert(ctx context.Context, rec Record) error
	ClaimBatch(ctx context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]Record, error)
	MarkPublished(ctx context.Context, id string, workerID string, publishedAt time.Time) error
	MarkFailed(ctx context.Context, id string, workerID string, errMsg string, nextAvailableAt time.Time, dead bool) error
	PruneOutbox(ctx context.Context, publishedBefore time.Time, limit int) (int64, error)
}

// OutboxReleaseStore is an optional extension allowing Relayer to return
// claimed-but-unattempted records to pending on graceful shutdown without burning attempts.
// expectedLockedUntil fences the release so a stale worker sharing workerID cannot release
// a newer lease.
type OutboxReleaseStore interface {
	ReleasePending(ctx context.Context, id, workerID string, expectedLockedUntil time.Time) error
}

// OutboxFencedStore is an optional extension allowing Relayer to fence
// MarkPublished and MarkFailed on expectedLockedUntil so a stale worker sharing
// workerID cannot overwrite a newer lease.
type OutboxFencedStore interface {
	MarkPublishedFenced(ctx context.Context, id, workerID string, expectedLockedUntil, publishedAt time.Time) error
	MarkFailedFenced(ctx context.Context, id, workerID, errMsg string, expectedLockedUntil, nextAvailableAt time.Time, dead bool) error
}

// InboxStore tracks processed message IDs per consumer group.
type InboxStore interface {
	RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error)
	PruneInbox(ctx context.Context, expiredBefore time.Time, limit int) (int64, error)
}

// IdempotencyStore manages distributed locks and cached responses for HTTP idempotency keys.
type IdempotencyStore interface {
	Acquire(ctx context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (AcquireResult, error)
	Complete(ctx context.Context, scope, key, lockToken string, status int, headers http.Header, body []byte, expiresAt time.Time) error
	Release(ctx context.Context, scope, key, lockToken string) error
	PruneIdempotency(ctx context.Context, expiredBefore time.Time, limit int) (int64, error)
}

// Publisher delivers an outbox record to a downstream transport or broker.
type Publisher interface {
	Publish(ctx context.Context, rec Record) error
}

// OutboxDeadLetterStore is an optional extension for operating on dead-lettered
// records (StatusDead).
type OutboxDeadLetterStore interface {
	// RequeueDead moves a dead record back to pending with attempts reset to
	// zero and availableAt as its next delivery time. It returns
	// ErrRecordNotFound when id does not refer to a dead record.
	RequeueDead(ctx context.Context, id string, availableAt time.Time) error

	// PruneDead deletes up to limit dead records created before createdBefore
	// and returns the number removed. A non-positive limit uses DefaultPruneLimit.
	PruneDead(ctx context.Context, createdBefore time.Time, limit int) (int64, error)
}
