package core

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	randv2 "math/rand/v2"
	"runtime/debug"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultMaxAttempts     = 5
	defaultBatchSize       = 50
	defaultPollInterval    = time.Second
	defaultLeaseDuration   = 30 * time.Second
	defaultBaseBackoff     = 2 * time.Second
	defaultMaxBackoff      = 5 * time.Minute
	defaultJitter          = 0.2
	defaultMarkTimeout     = 5 * time.Second
	maxOutboxLastErrorSize = 60000
)

var errLeaseExpired = errors.New("outbox: record lease expired")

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

// IDGenerator generates time-ordered unique message identifiers safely across goroutines.
type IDGenerator struct {
	gen monotonicIDGen
}

// NewIDGenerator returns a new IDGenerator with an independent sub-millisecond counter.
func NewIDGenerator() *IDGenerator {
	return &IDGenerator{}
}

// WithOutboxIDGenerator configures a shared IDGenerator across Outbox instances
// so bursts within the same millisecond remain strictly monotonic.
func WithOutboxIDGenerator(g *IDGenerator) OutboxOption {
	return func(o *Outbox) {
		if g != nil {
			o.idGen = g
		}
	}
}

// Outbox writes outbound messages into an OutboxStore.
type Outbox struct {
	store              OutboxStore
	clock              Clock
	defaultMaxAttempts int
	idGen              *IDGenerator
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
		idGen:              NewIDGenerator(),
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
		id, err = o.idGen.gen.next(now)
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

	payload := cloneBytes(msg.Payload)
	if payload == nil {
		payload = []byte{}
	}

	rec := Record{
		ID:           id,
		Topic:        msg.Topic,
		AggregateKey: msg.AggregateKey,
		Payload:      payload,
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
func WithBackoff(base, maxDelay time.Duration) RelayerOption {
	return func(r *Relayer) {
		if base > 0 {
			r.baseBackoff = base
		}
		if maxDelay > 0 {
			r.maxBackoff = maxDelay
		}
		if r.maxBackoff < r.baseBackoff {
			r.maxBackoff = r.baseBackoff
		}
	}
}

// WithPublishTimeout bounds each Publisher.Publish call. The effective bound is
// the smaller of d and the time remaining on the record's lease. Non-positive
// values leave only the lease bound in place.
func WithPublishTimeout(d time.Duration) RelayerOption {
	return func(r *Relayer) {
		if d > 0 {
			r.publishTimeout = d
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

// WithErrorHandler installs a callback invoked for poll/mark errors during Run.
func WithErrorHandler(fn func(error)) RelayerOption {
	return func(r *Relayer) {
		r.errorHandler = fn
	}
}

// WithLogger configures structured logging for relayer errors when no custom error handler is set.
func WithLogger(logger *slog.Logger) RelayerOption {
	return func(r *Relayer) {
		r.logger = logger
	}
}

// WithJitter sets the symmetric backoff jitter fraction in [0, 1].
// A value of 0 disables jitter; the default is 0.2 (+/-20%).
func WithJitter(fraction float64) RelayerOption {
	return func(r *Relayer) {
		if math.IsNaN(fraction) || math.IsInf(fraction, 0) {
			r.jitter = 0
			return
		}
		if fraction < 0 {
			fraction = 0
		}
		if fraction > 1 {
			fraction = 1
		}
		r.jitter = fraction
	}
}

// Relayer polls pending outbox records and delivers them to a Publisher.
type Relayer struct {
	store          OutboxStore
	publisher      Publisher
	clock          Clock
	workerID       string
	batchSize      int
	pollInterval   time.Duration
	leaseDuration  time.Duration
	baseBackoff    time.Duration
	maxBackoff     time.Duration
	jitter         float64
	publishTimeout time.Duration
	errorHandler   func(error)
	logger         *slog.Logger
}

// NewRelayer constructs a Relayer worker.
func NewRelayer(store OutboxStore, pub Publisher, opts ...RelayerOption) (*Relayer, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if pub == nil {
		return nil, ErrNilPublisher
	}

	r := &Relayer{
		store:         store,
		publisher:     pub,
		clock:         RealClock{},
		batchSize:     defaultBatchSize,
		pollInterval:  defaultPollInterval,
		leaseDuration: defaultLeaseDuration,
		baseBackoff:   defaultBaseBackoff,
		maxBackoff:    defaultMaxBackoff,
		jitter:        defaultJitter,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.workerID == "" {
		var idGen monotonicIDGen
		workerID, err := idGen.next(r.clock.Now())
		if err != nil {
			workerID = "worker-default"
		}
		r.workerID = workerID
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
	processed := 0
	for i, rec := range records {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			r.releaseUnattempted(ctx, records[i:], &errs)
			break
		}
		if rec.LockedUntil != nil && !r.clock.Now().Before(*rec.LockedUntil) {
			r.releaseUnattempted(ctx, records[i:], &errs)
			break
		}
		processed++

		if rec.MaxAttempts > 0 && rec.Attempts > rec.MaxAttempts {
			markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultMarkTimeout)
			markErr := r.markFailed(markCtx, rec, "max attempts exceeded", r.clock.Now(), true)
			cancel()
			if markErr != nil {
				errs = append(errs, markErr)
			}
			continue
		}

		if pubErr := r.safePublish(ctx, rec); pubErr != nil {
			if errors.Is(pubErr, errLeaseExpired) {
				processed--
				r.releaseUnattempted(ctx, records[i:], &errs)
				break
			}
			// Leave the in-flight record leased for recovery; release unattempted records immediately.
			if ctx.Err() != nil && (errors.Is(pubErr, context.Canceled) || errors.Is(pubErr, context.DeadlineExceeded)) {
				errs = append(errs, pubErr)
				r.releaseUnattempted(ctx, records[i+1:], &errs)
				break
			}
			dead := rec.MaxAttempts > 0 && rec.Attempts >= rec.MaxAttempts
			nextAt := r.clock.Now().Add(r.backoffDuration(rec.Attempts))
			errMsg := truncateUTF8(pubErr.Error(), maxOutboxLastErrorSize)
			markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultMarkTimeout)
			markErr := r.markFailed(markCtx, rec, errMsg, nextAt, dead)
			cancel()
			if markErr != nil {
				errs = append(errs, markErr)
			}
			continue
		}

		markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultMarkTimeout)
		markErr := r.markPublished(markCtx, rec, r.clock.Now())
		cancel()
		if markErr != nil {
			errs = append(errs, markErr)
		}
	}

	return processed, errors.Join(errs...)
}

func (r *Relayer) markPublished(ctx context.Context, rec Record, publishedAt time.Time) error {
	if rec.LockedUntil != nil {
		if fs, ok := r.store.(OutboxFencedStore); ok {
			return fs.MarkPublishedFenced(ctx, rec.ID, r.workerID, *rec.LockedUntil, publishedAt)
		}
	}
	return r.store.MarkPublished(ctx, rec.ID, r.workerID, publishedAt)
}

func (r *Relayer) markFailed(ctx context.Context, rec Record, errMsg string, nextAvailableAt time.Time, dead bool) error {
	if rec.LockedUntil != nil {
		if fs, ok := r.store.(OutboxFencedStore); ok {
			return fs.MarkFailedFenced(ctx, rec.ID, r.workerID, errMsg, *rec.LockedUntil, nextAvailableAt, dead)
		}
	}
	return r.store.MarkFailed(ctx, rec.ID, r.workerID, errMsg, nextAvailableAt, dead)
}

func (r *Relayer) releaseUnattempted(ctx context.Context, records []Record, errs *[]error) {
	releaser, ok := r.store.(OutboxReleaseStore)
	if !ok || len(records) == 0 {
		return
	}
	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultMarkTimeout)
	defer cancel()
	for _, rec := range records {
		if rec.LockedUntil == nil {
			continue
		}
		if err := releaser.ReleasePending(relCtx, rec.ID, r.workerID, *rec.LockedUntil); err != nil {
			*errs = append(*errs, err)
		}
	}
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func (r *Relayer) safePublish(ctx context.Context, rec Record) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("outbox: publisher panic: %v\n%s", recovered, panicStackSummary())
		}
	}()
	timeout := r.publishTimeout
	if rec.LockedUntil != nil {
		remaining := rec.LockedUntil.Sub(r.clock.Now())
		if remaining <= 0 {
			return errLeaseExpired
		}
		if timeout <= 0 || remaining < timeout {
			timeout = remaining
		}
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return r.publisher.Publish(ctx, rec)
}

func panicStackSummary() string {
	const maxStack = 1024
	stack := string(debug.Stack())
	if len(stack) > maxStack {
		stack = truncateUTF8(stack, maxStack) + "..."
	}
	return stack
}

func flattenErrors(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, e := range j.Unwrap() {
			out = append(out, flattenErrors(e)...)
		}
		return out
	}
	return []error{err}
}

func (r *Relayer) reportError(err error) {
	if err == nil {
		return
	}
	if r.errorHandler != nil {
		r.errorHandler(err)
		return
	}
	if r.logger != nil {
		r.logger.Error("outbox relayer error", "worker_id", r.workerID, "err", err)
	}
}

// Run polls continuously until ctx is cancelled.
func (r *Relayer) Run(ctx context.Context) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		processed, err := r.PollOnce(ctx)
		if err != nil {
			ctxErr := ctx.Err()
			for _, e := range flattenErrors(err) {
				if ctxErr != nil && errors.Is(e, ctxErr) {
					continue
				}
				r.reportError(e)
			}
			if ctxErr != nil {
				return ctxErr
			}
		}
		if err == nil && processed == r.batchSize && ctx.Err() == nil {
			continue
		}

		if timer == nil {
			timer = time.NewTimer(r.pollInterval)
		} else {
			timer.Stop()
			timer.Reset(r.pollInterval)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *Relayer) backoffDuration(attempts int) time.Duration {
	var base time.Duration
	if attempts <= 1 {
		base = r.baseBackoff
		if base > r.maxBackoff {
			base = r.maxBackoff
		}
	} else {
		exp := float64(attempts - 1)
		scaled := float64(r.baseBackoff) * math.Pow(2, exp)
		if scaled >= float64(r.maxBackoff) || math.IsInf(scaled, 1) || math.IsNaN(scaled) {
			base = r.maxBackoff
		} else {
			base = time.Duration(scaled)
		}
	}
	if r.jitter <= 0 || base <= 0 {
		return base
	}
	// Symmetric jitter in [1-jitter, 1+jitter], capped at maxBackoff.
	factor := 1 + (randv2.Float64()*2-1)*r.jitter
	scaled := float64(base) * factor
	if math.IsNaN(scaled) || math.IsInf(scaled, 1) || scaled >= float64(r.maxBackoff) {
		return r.maxBackoff
	}
	if scaled < 0 {
		return 0
	}
	return time.Duration(scaled)
}

// monotonicIDGen generates 32-hex-char time-ordered identifiers (UUIDv7-style layout)
// with a mutex-guarded 12-bit sub-millisecond counter so bursts within 1ms and backward
// clock steps remain strictly monotonic per generator instance.
type monotonicIDGen struct {
	mu      sync.Mutex
	lastMs  uint64
	lastSeq uint16
}

func (g *monotonicIDGen) next(now time.Time) (string, error) {
	var ms uint64
	if milli := now.UnixMilli(); milli > 0 {
		ms = uint64(milli)
	}

	g.mu.Lock()
	if ms <= g.lastMs {
		ms = g.lastMs
		if g.lastSeq < 0x0fff {
			g.lastSeq++
		} else {
			ms++
			g.lastMs = ms
			g.lastSeq = 0
		}
	} else {
		g.lastMs = ms
		g.lastSeq = 0
	}
	seq := g.lastSeq
	g.mu.Unlock()

	var raw [16]byte
	binary.BigEndian.PutUint32(raw[0:4], uint32(ms>>16))
	binary.BigEndian.PutUint16(raw[4:6], uint16(ms))
	if _, err := rand.Read(raw[8:]); err != nil {
		return "", err
	}
	raw[6] = 0x70 | byte((seq>>8)&0x0f)
	raw[7] = byte(seq)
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
