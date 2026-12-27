package core

import (
	"context"
	"net/http"
	"time"
)

// Clock supplies the current time for scheduling, leases, and expiration.
type Clock interface {
	Now() time.Time
}

// RealClock returns wall-clock UTC time.
type RealClock struct{}

func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// OutboxStore persists and leases outbox records.
type OutboxStore interface {
	Insert(ctx context.Context, rec Record) error
	ClaimBatch(ctx context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]Record, error)
	MarkPublished(ctx context.Context, id string, workerID string, publishedAt time.Time) error
	MarkFailed(ctx context.Context, id string, workerID string, errMsg string, nextAvailableAt time.Time, dead bool) error
	Prune(ctx context.Context, publishedBefore time.Time, limit int) (int64, error)
}

// InboxStore tracks processed message IDs per consumer group.
type InboxStore interface {
	RecordIfAbsent(ctx context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error)
	Prune(ctx context.Context, expiredBefore time.Time, limit int) (int64, error)
}

// IdempotencyStore manages distributed locks and cached responses for HTTP idempotency keys.
type IdempotencyStore interface {
	Acquire(ctx context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (AcquireResult, error)
	Complete(ctx context.Context, scope, key string, status int, headers http.Header, body []byte, expiresAt time.Time) error
	Release(ctx context.Context, scope, key string) error
	Prune(ctx context.Context, expiredBefore time.Time, limit int) (int64, error)
}

// Publisher delivers an outbox record to a downstream transport or broker.
type Publisher interface {
	Publish(ctx context.Context, rec Record) error
}
