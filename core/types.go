package core

import (
	"errors"
	"net/http"
	"time"
)

// Status represents the lifecycle state of an outbox message.
type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusPublished  Status = "published"
	StatusDead       Status = "dead"
)

// IdempotencyStatus represents the lifecycle state of an HTTP idempotency key.
type IdempotencyStatus string

const (
	IdempotencyInProgress IdempotencyStatus = "in_progress"
	IdempotencyCompleted  IdempotencyStatus = "completed"
)

// Sentinel errors returned by core components.
var (
	ErrEmptyTopic                = errors.New("outbox: message topic is required")
	ErrEmptyConsumerGroup        = errors.New("inbox: consumer group is required")
	ErrEmptyMessageID            = errors.New("inbox: message id is required")
	ErrNilStore                  = errors.New("outbox: store is required")
	ErrNilPublisher              = errors.New("outbox: publisher is required")
	ErrRecordNotFound            = errors.New("outbox: record not found")
	ErrIdempotencyConflict       = errors.New("idempotency: request with same key is already in progress")
	ErrIdempotencyPayloadMismatch = errors.New("idempotency: request payload does not match existing key")
)

// Message defines an outbound event to be persisted in the transactional outbox.
type Message struct {
	ID           string
	Topic        string
	AggregateKey string
	Payload      []byte
	Headers      map[string]string
	MaxAttempts  int
	AvailableAt  time.Time
}

// Record represents a persisted outbox message.
type Record struct {
	ID           string
	Topic        string
	AggregateKey string
	Payload      []byte
	Headers      map[string]string
	Status       Status
	Attempts     int
	MaxAttempts  int
	AvailableAt  time.Time
	LockedUntil  *time.Time
	LockedBy     string
	LastError    string
	CreatedAt    time.Time
	PublishedAt  *time.Time
}

// IdempotencyEntry stores the state and cached HTTP response for an idempotency key.
type IdempotencyEntry struct {
	Scope           string
	Key             string
	RequestHash     string
	Status          IdempotencyStatus
	ResponseStatus  int
	ResponseHeaders http.Header
	ResponseBody    []byte
	LockedUntil     time.Time
	ExpiresAt       time.Time
}

// AcquireResult is returned by IdempotencyStore.Acquire.
type AcquireResult struct {
	Acquired bool
	Entry    IdempotencyEntry
}
