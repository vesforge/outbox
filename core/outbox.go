package core

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"time"
)

const (
	defaultMaxAttempts   = 5
	defaultBatchSize     = 50
	defaultPollInterval  = time.Second
	defaultLeaseDuration = 30 * time.Second
	defaultBaseBackoff   = 2 * time.Second
	defaultMaxBackoff    = 5 * time.Minute
)

// OutboxOption configures an Outbox producer.
type OutboxOption func(*Outbox)

// WithOutboxClock sets the clock used for timestamps and IDs.
func WithOutboxClock(c Clock) OutboxOption {
	return func(o *Outbox) {
		if c != nil {
			o.clock = c
		}
	}
}

// WithDefaultMaxAttempts overrides the default max delivery attempts for new messages.
func WithDefaultMaxAttempts(n int) OutboxOption {
	return func(o *Outbox) {
		if n > 0 {
			o.defaultMaxAttempts = n
		}
	}
}

// Outbox writes outbound messages into an OutboxStore.
type Outbox struct {
	store              OutboxStore
	clock              Clock
	defaultMaxAttempts int
}

// NewOutbox constructs an Outbox producer.
func NewOutbox(store OutboxStore, opts ...OutboxOption) (*Outbox, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	o := &Outbox{
		store:              store,
		clock:              RealClock{},
		defaultMaxAttempts: defaultMaxAttempts,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o, nil
}

// Publish validates and inserts a message into the outbox store using ctx.
func (o *Outbox) Publish(ctx context.Context, msg Message) (string, error) {
	if msg.Topic == "" {
		return "", ErrEmptyTopic
	}

	now := o.clock.Now()
	id := msg.ID
	if id == "" {
		var err error
		id, err = generateMonotonicID(now)
		if err != nil {
			return "", fmt.Errorf("outbox: generate id: %w", err)
		}
	}

	maxAttempts := msg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = o.defaultMaxAttempts
	}

	availableAt := msg.AvailableAt
	if availableAt.IsZero() {
		availableAt = now
	}

	rec := Record{
		ID:           id,
		Topic:        msg.Topic,
		AggregateKey: msg.AggregateKey,
		Payload:      cloneBytes(msg.Payload),
		Headers:      cloneHeaders(msg.Headers),
		Status:       StatusPending,
		Attempts:     0,
		MaxAttempts:  maxAttempts,
		AvailableAt:  availableAt.UTC(),
		CreatedAt:    now.UTC(),
	}

	if err := o.store.Insert(ctx, rec); err != nil {
		return "", err
	}
	return id, nil
}

// RelayerOption configures a Relayer worker.
type RelayerOption func(*Relayer)

// WithWorkerID sets the unique worker identifier used for leases.
func WithWorkerID(id string) RelayerOption {
	return func(r *Relayer) {
		if id != "" {
			r.workerID = id
		}
	}
}

// WithBatchSize sets the maximum number of records claimed per poll cycle.
func WithBatchSize(size int) RelayerOption {
	return func(r *Relayer) {
		if size > 0 {
			r.batchSize = size
		}
	}
}

// WithPollInterval sets the wait duration between polls when no records are pending.
func WithPollInterval(d time.Duration) RelayerOption {
	return func(r *Relayer) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// WithLeaseDuration sets how long a claimed batch remains leased to this worker.
func WithLeaseDuration(d time.Duration) RelayerOption {
	return func(r *Relayer) {
		if d > 0 {
			r.leaseDuration = d
		}
	}
}

// WithBackoff configures exponential backoff for failed deliveries.
func WithBackoff(base, max time.Duration) RelayerOption {
	return func(r *Relayer) {
		if base > 0 {
			r.baseBackoff = base
		}
		if max > 0 {
			r.maxBackoff = max
		}
	}
}

// WithRelayerClock sets the clock used for lease and retry calculations.
func WithRelayerClock(c Clock) RelayerOption {
	return func(r *Relayer) {
		if c != nil {
			r.clock = c
		}
	}
}

// Relayer polls pending outbox records and delivers them to a Publisher.
type Relayer struct {
	store         OutboxStore
	publisher     Publisher
	clock         Clock
	workerID      string
	batchSize     int
	pollInterval  time.Duration
	leaseDuration time.Duration
	baseBackoff   time.Duration
	maxBackoff    time.Duration
}

// NewRelayer constructs a Relayer worker.
func NewRelayer(store OutboxStore, pub Publisher, opts ...RelayerOption) (*Relayer, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if pub == nil {
		return nil, ErrNilPublisher
	}

	workerID, err := generateMonotonicID(time.Now().UTC())
	if err != nil {
		workerID = "worker-default"
	}

	r := &Relayer{
		store:         store,
		publisher:     pub,
		clock:         RealClock{},
		workerID:      workerID,
		batchSize:     defaultBatchSize,
		pollInterval:  defaultPollInterval,
		leaseDuration: defaultLeaseDuration,
		baseBackoff:   defaultBaseBackoff,
		maxBackoff:    defaultMaxBackoff,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r, nil
}

// PollOnce claims up to batchSize ready records and attempts to publish each one.
func (r *Relayer) PollOnce(ctx context.Context) (int, error) {
	now := r.clock.Now()
	records, err := r.store.ClaimBatch(ctx, r.workerID, r.batchSize, r.leaseDuration, now)
	if err != nil {
		return 0, err
	}

	var errs []error
	for _, rec := range records {
		if pubErr := r.publisher.Publish(ctx, rec); pubErr != nil {
			dead := rec.Attempts >= rec.MaxAttempts
			nextAt := r.clock.Now().Add(r.backoffDuration(rec.Attempts))
			if markErr := r.store.MarkFailed(ctx, rec.ID, r.workerID, pubErr.Error(), nextAt, dead); markErr != nil {
				errs = append(errs, markErr)
			}
			continue
		}

		if markErr := r.store.MarkPublished(ctx, rec.ID, r.workerID, r.clock.Now()); markErr != nil {
			errs = append(errs, markErr)
		}
	}

	return len(records), errors.Join(errs...)
}

// Run polls continuously until ctx is cancelled.
func (r *Relayer) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		processed, err := r.PollOnce(ctx)
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if processed == r.batchSize && ctx.Err() == nil {
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (r *Relayer) backoffDuration(attempts int) time.Duration {
	if attempts <= 1 {
		if r.baseBackoff > r.maxBackoff {
			return r.maxBackoff
		}
		return r.baseBackoff
	}
	exp := float64(attempts - 1)
	scaled := float64(r.baseBackoff) * math.Pow(2, exp)
	if scaled >= float64(r.maxBackoff) || math.IsInf(scaled, 1) || math.IsNaN(scaled) {
		return r.maxBackoff
	}
	return time.Duration(scaled)
}

// generateMonotonicID generates a 32-hex-char time-ordered identifier (UUIDv7-style layout).
func generateMonotonicID(now time.Time) (string, error) {
	var raw [16]byte
	ms := uint64(now.UnixMilli())
	binary.BigEndian.PutUint32(raw[0:4], uint32(ms>>16))
	binary.BigEndian.PutUint16(raw[4:6], uint16(ms))
	if _, err := rand.Read(raw[6:]); err != nil {
		return "", err
	}
	raw[6] = (raw[6] & 0x0f) | 0x70
	raw[8] = (raw[8] & 0x3f) | 0x80
	return hex.EncodeToString(raw[:]), nil
}

func cloneBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func cloneHeaders(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	return maps.Clone(src)
}
