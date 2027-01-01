package core

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type publisherFunc func(ctx context.Context, rec Record) error

func (f publisherFunc) Publish(ctx context.Context, rec Record) error {
	return f(ctx, rec)
}

func TestOutboxPublishAndRelaySuccess(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC))
	store := NewMemoryStore()

	ob, err := NewOutbox(store, WithOutboxClock(clk))
	if err != nil {
		t.Fatalf("NewOutbox: %v", err)
	}

	id, err := ob.Publish(ctx, Message{
		Topic:        "shipment.created",
		AggregateKey: "shp-1001",
		Payload:      []byte(`{"id":"shp-1001"}`),
		Headers:      map[string]string{"traceparent": "00-abc-123-01"},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if id == "" {
		t.Fatal("expected generated message id")
	}

	var received []Record
	pub := publisherFunc(func(_ context.Context, rec Record) error {
		received = append(received, rec)
		return nil
	})

	relayer, err := NewRelayer(store, pub, WithWorkerID("w-1"), WithRelayerClock(clk))
	if err != nil {
		t.Fatalf("NewRelayer: %v", err)
	}

	n, err := relayer.PollOnce(ctx)
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if n != 1 || len(received) != 1 {
		t.Fatalf("expected 1 processed and received record, got processed=%d received=%d", n, len(received))
	}
	if received[0].Topic != "shipment.created" || received[0].AggregateKey != "shp-1001" {
		t.Fatalf("unexpected record: %+v", received[0])
	}

	rec, ok := store.Get(id)
	if !ok {
		t.Fatalf("record %s missing from store", id)
	}
	if rec.Status != StatusPublished || rec.PublishedAt == nil {
		t.Fatalf("expected published status with timestamp, got %+v", rec)
	}
}

func TestRelayerBackoffAndDLQ(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC))
	store := NewMemoryStore()

	ob, err := NewOutbox(store, WithOutboxClock(clk))
	if err != nil {
		t.Fatalf("NewOutbox: %v", err)
	}
	id, err := ob.Publish(ctx, Message{
		Topic:       "webhook.dispatch",
		Payload:     []byte(`{"event":"delivered"}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	pub := publisherFunc(func(_ context.Context, _ Record) error {
		return errors.New("broker unavailable")
	})

	relayer, err := NewRelayer(
		store,
		pub,
		WithWorkerID("w-1"),
		WithRelayerClock(clk),
		WithBackoff(2*time.Second, 30*time.Second),
	)
	if err != nil {
		t.Fatalf("NewRelayer: %v", err)
	}

	// Attempt 1 fails -> pending with 2s backoff.
	if n, err := relayer.PollOnce(ctx); err != nil || n != 1 {
		t.Fatalf("attempt 1: n=%d err=%v", n, err)
	}
	rec, _ := store.Get(id)
	if rec.Status != StatusPending || rec.Attempts != 1 {
		t.Fatalf("after attempt 1 expected pending/1, got %s/%d", rec.Status, rec.Attempts)
	}

	// Before backoff expires nothing should be claimed.
	clk.Advance(time.Second)
	if n, err := relayer.PollOnce(ctx); err != nil || n != 0 {
		t.Fatalf("expected 0 claimed during backoff, got n=%d err=%v", n, err)
	}

	// Attempt 2 fails -> dead (DLQ).
	clk.Advance(2 * time.Second)
	if n, err := relayer.PollOnce(ctx); err != nil || n != 1 {
		t.Fatalf("attempt 2: n=%d err=%v", n, err)
	}
	rec, _ = store.Get(id)
	if rec.Status != StatusDead || rec.Attempts != 2 || rec.LastError != "broker unavailable" {
		t.Fatalf("expected dead after max attempts, got %+v", rec)
	}
}

func TestRelayerLeaseRecovery(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC))
	store := NewMemoryStore()

	ob, _ := NewOutbox(store, WithOutboxClock(clk))
	id, err := ob.Publish(ctx, Message{
		Topic:   "order.paid",
		Payload: []byte(`{"order_id":"o-1"}`),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Worker 1 claims the record and crashes before marking published/failed.
	claimed, err := store.ClaimBatch(ctx, "crashed-worker", 10, 30*time.Second, clk.Now())
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimBatch: len=%d err=%v", len(claimed), err)
	}

	var recovered int
	relayer, _ := NewRelayer(
		store,
		publisherFunc(func(_ context.Context, _ Record) error {
			recovered++
			return nil
		}),
		WithWorkerID("healthy-worker"),
		WithRelayerClock(clk),
	)

	// Still leased -> healthy worker skips it.
	clk.Advance(10 * time.Second)
	if n, err := relayer.PollOnce(ctx); err != nil || n != 0 {
		t.Fatalf("expected 0 while lease active, got n=%d err=%v", n, err)
	}

	// Lease expires -> healthy worker recovers and publishes.
	clk.Advance(25 * time.Second)
	if n, err := relayer.PollOnce(ctx); err != nil || n != 1 {
		t.Fatalf("expected 1 recovered record, got n=%d err=%v", n, err)
	}
	if recovered != 1 {
		t.Fatalf("expected recovered=1, got %d", recovered)
	}
	rec, _ := store.Get(id)
	if rec.Status != StatusPublished {
		t.Fatalf("expected published after recovery, got %s", rec.Status)
	}
}

func TestInboxDeduplication(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryStore()
	inbox, err := NewInbox(store)
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}

	var calls int
	executed, err := inbox.Process(ctx, "billing-service", "msg-1", "shipment.delivered", func(_ context.Context) error {
		calls++
		return nil
	})
	if err != nil || !executed || calls != 1 {
		t.Fatalf("first process: executed=%v calls=%d err=%v", executed, calls, err)
	}

	// Duplicate delivery for same consumer group is skipped.
	executed, err = inbox.Process(ctx, "billing-service", "msg-1", "shipment.delivered", func(_ context.Context) error {
		calls++
		return nil
	})
	if err != nil || executed || calls != 1 {
		t.Fatalf("duplicate process: executed=%v calls=%d err=%v", executed, calls, err)
	}

	// Different consumer group processes independently.
	executed, err = inbox.Process(ctx, "analytics-service", "msg-1", "shipment.delivered", func(_ context.Context) error {
		calls++
		return nil
	})
	if err != nil || !executed || calls != 2 {
		t.Fatalf("other group process: executed=%v calls=%d err=%v", executed, calls, err)
	}
}

func TestHTTPIdempotencyConcurrentRace(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	var handlerCalls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	base := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := handlerCalls.Add(1)
		if n == 1 {
			close(started)
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"shipment_id":"shp-999"}`))
	})

	handler := HTTPMiddleware(IdempotencyConfig{
		Store:        store,
		TTL:          time.Hour,
		LockDuration: 30 * time.Second,
	})(base)

	const total = 20
	statuses := make([]int, total)
	replayed := make([]string, total)

	var wg sync.WaitGroup
	wg.Add(total)
	for i := range total {
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":50000}`))
			req.Header.Set("Idempotency-Key", "key-race-1")
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			statuses[idx] = rr.Code
			replayed[idx] = rr.Header().Get("X-Idempotent-Replayed")
		}(i)
	}

	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := handlerCalls.Load(); got != 1 {
		t.Fatalf("expected handler to execute exactly once, executed %d times", got)
	}

	var created, conflict int
	for i, code := range statuses {
		switch code {
		case http.StatusCreated:
			created++
		case http.StatusConflict:
			conflict++
		default:
			t.Fatalf("goroutine %d got unexpected status %d", i, code)
		}
	}
	if created < 1 {
		t.Fatalf("expected at least 1 created response, got created=%d conflict=%d", created, conflict)
	}

	// Subsequent retry after completion replays the exact 201 response.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":50000}`))
	req.Header.Set("Idempotency-Key", "key-race-1")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusCreated || rr.Header().Get("X-Idempotent-Replayed") != "true" {
		t.Fatalf("expected replayed 201, got code=%d replayed=%q", rr.Code, rr.Header().Get("X-Idempotent-Replayed"))
	}
	if got := handlerCalls.Load(); got != 1 {
		t.Fatalf("expected handlerCalls to remain 1 after replay, got %d", got)
	}
}

func TestHTTPIdempotencyPayloadMismatch(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	handler := HTTPMiddleware(IdempotencyConfig{
		Store: store,
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(`{"amount":100}`))
	req1.Header.Set("Idempotency-Key", "key-mismatch")
	rr1 := httptest.NewRecorder()
	handler.ServeHTTP(rr1, req1)
	if rr1.Code != http.StatusCreated {
		t.Fatalf("first request expected 201, got %d", rr1.Code)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(`{"amount":200}`))
	req2.Header.Set("Idempotency-Key", "key-mismatch")
	rr2 := httptest.NewRecorder()
	handler.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatched payload expected 422, got %d", rr2.Code)
	}
}

func TestHTTPIdempotencyDoesNotCache5xx(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	var calls atomic.Int32
	handler := HTTPMiddleware(IdempotencyConfig{
		Store: store,
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "temporary outage", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	req1.Header.Set("Idempotency-Key", "key-5xx")
	rr1 := httptest.NewRecorder()
	handler.ServeHTTP(rr1, req1)
	if rr1.Code != http.StatusInternalServerError {
		t.Fatalf("first request expected 500, got %d", rr1.Code)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	req2.Header.Set("Idempotency-Key", "key-5xx")
	rr2 := httptest.NewRecorder()
	handler.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("retry after 500 expected 200, got %d", rr2.Code)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 handler invocations, got %d", calls.Load())
	}
}

func TestMemoryStoreHardening(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	store := NewMemoryStore()

	// Store handle accessors return usable store implementations.
	if store.Outbox() == nil || store.Inbox() == nil || store.Idempotency() == nil {
		t.Fatal("expected non-nil store handles from MemoryStore")
	}

	// Nil payload normalized to empty byte slice, duplicate ID rejected.
	ob, _ := NewOutbox(store.Outbox(), WithOutboxClock(newFakeClock(now)))
	id, err := ob.Publish(ctx, Message{ID: "dup-1", Topic: "t.nil", Payload: nil})
	if err != nil || id != "dup-1" {
		t.Fatalf("first publish: id=%s err=%v", id, err)
	}
	rec, ok := store.Get("dup-1")
	if !ok || rec.Payload == nil {
		t.Fatalf("expected non-nil empty payload, got ok=%v payload=%#v", ok, rec.Payload)
	}
	if _, err := ob.Publish(ctx, Message{ID: "dup-1", Topic: "t.nil"}); !errors.Is(err, ErrDuplicateMessageID) {
		t.Fatalf("expected ErrDuplicateMessageID, got %v", err)
	}

	// Empty workerID rejected on MarkPublished / MarkFailed.
	if err := store.MarkPublished(ctx, "dup-1", "", now); !errors.Is(err, ErrEmptyWorkerID) {
		t.Fatalf("MarkPublished empty workerID expected ErrEmptyWorkerID, got %v", err)
	}
	if err := store.MarkFailed(ctx, "dup-1", "", "e", now, false); !errors.Is(err, ErrEmptyWorkerID) {
		t.Fatalf("MarkFailed empty workerID expected ErrEmptyWorkerID, got %v", err)
	}

	// MarkPublished on pending (not processing) or missing record is a no-op (SQL parity).
	if err := store.MarkPublished(ctx, "dup-1", "w-1", now); err != nil {
		t.Fatalf("MarkPublished on pending: %v", err)
	}
	if err := store.MarkPublished(ctx, "nonexistent", "w-1", now); err != nil {
		t.Fatalf("MarkPublished on missing record expected nil, got %v", err)
	}
	if err := store.MarkFailed(ctx, "nonexistent", "w-1", "err", now, false); err != nil {
		t.Fatalf("MarkFailed on missing record expected nil, got %v", err)
	}
	if err := store.MarkPublishedFenced(ctx, "nonexistent", "w-1", now, now); err != nil {
		t.Fatalf("MarkPublishedFenced on missing record expected nil, got %v", err)
	}
	if err := store.MarkFailedFenced(ctx, "nonexistent", "w-1", "err", now, now, true); err != nil {
		t.Fatalf("MarkFailedFenced on missing record expected nil, got %v", err)
	}
	rec, _ = store.Get("dup-1")
	if rec.Status != StatusPending {
		t.Fatalf("expected pending record unchanged, got %s", rec.Status)
	}

	// ClaimBatch prioritizes ready pending over expired processing.
	_, _ = ob.Publish(ctx, Message{ID: "exp-1", Topic: "t.exp", AvailableAt: now.Add(-time.Hour)})
	_, _ = store.ClaimBatch(ctx, "dead-w", 1, time.Second, now.Add(-time.Minute))
	// Now exp-1 is processing with expired lease, dup-1 is pending at now.
	claimed, err := store.ClaimBatch(ctx, "live-w", 1, 30*time.Second, now)
	if err != nil || len(claimed) != 1 || claimed[0].ID != "dup-1" {
		t.Fatalf("expected pending dup-1 prioritized over expired exp-1, got %+v err=%v", claimed, err)
	}
	// Next claim gets expired exp-1.
	claimed2, err := store.ClaimBatch(ctx, "live-w", 1, 30*time.Second, now)
	if err != nil || len(claimed2) != 1 || claimed2[0].ID != "exp-1" {
		t.Fatalf("expected expired exp-1 next, got %+v err=%v", claimed2, err)
	}

	// Prune methods default limit <= 0 to DefaultPruneLimit.
	_ = store.MarkPublished(ctx, "dup-1", "live-w", now.Add(-time.Hour))
	if n, err := store.PruneOutbox(ctx, now, 0); err != nil || n != 1 {
		t.Fatalf("PruneOutbox expected 1, got %d err=%v", n, err)
	}
	_, _ = store.RecordIfAbsent(ctx, "g", "m", "t", now.Add(-2*time.Hour), now.Add(-time.Hour))
	if n, err := store.PruneInbox(ctx, now, 0); err != nil || n != 1 {
		t.Fatalf("PruneInbox expected 1, got %d err=%v", n, err)
	}
	_, _ = store.Acquire(ctx, "s", "k", "h", now.Add(-2*time.Hour), now.Add(-time.Hour), now.Add(-time.Hour))
	if n, err := store.PruneIdempotency(ctx, now, 0); err != nil || n != 1 {
		t.Fatalf("PruneIdempotency expected 1, got %d err=%v", n, err)
	}
}

func TestIdempotencyFencingTokenAndStaleLockMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	store := NewMemoryStore()

	// Worker A acquires key.
	resA, err := store.Acquire(ctx, "POST /pay", "k-fence", "hash-1", now, now.Add(10*time.Second), now.Add(time.Hour))
	if err != nil || !resA.Acquired || resA.Entry.LockToken == "" {
		t.Fatalf("acquire A failed: %+v err=%v", resA, err)
	}

	// Stale lock with DIFFERENT hash returns mismatch and does NOT reclaim.
	_, err = store.Acquire(ctx, "POST /pay", "k-fence", "hash-2", now.Add(20*time.Second), now.Add(30*time.Second), now.Add(time.Hour))
	if !errors.Is(err, ErrIdempotencyPayloadMismatch) {
		t.Fatalf("expected payload mismatch on stale lock, got %v", err)
	}

	// Worker B reclaims stale lock with matching hash -> gets new token.
	resB, err := store.Acquire(ctx, "POST /pay", "k-fence", "hash-1", now.Add(20*time.Second), now.Add(50*time.Second), now.Add(time.Hour))
	if err != nil || !resB.Acquired || resB.Entry.LockToken == resA.Entry.LockToken {
		t.Fatalf("acquire B failed or reused token: A=%q B=%+v err=%v", resA.Entry.LockToken, resB, err)
	}

	// Stale Worker A Complete/Release with old token must be ignored.
	_ = store.Complete(ctx, "POST /pay", "k-fence", resA.Entry.LockToken, http.StatusCreated, nil, []byte("stale"), now.Add(time.Hour))
	_ = store.Release(ctx, "POST /pay", "k-fence", resA.Entry.LockToken)

	// Worker B still holds active lock.
	_, err = store.Acquire(ctx, "POST /pay", "k-fence", "hash-1", now.Add(25*time.Second), now.Add(60*time.Second), now.Add(time.Hour))
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected conflict because worker B still owns lock, got %v", err)
	}

	// Worker B Complete with valid token succeeds.
	_ = store.Complete(ctx, "POST /pay", "k-fence", resB.Entry.LockToken, http.StatusOK, nil, []byte("fresh"), now.Add(time.Hour))
	replay, err := store.Acquire(ctx, "POST /pay", "k-fence", "hash-1", now.Add(25*time.Second), now.Add(60*time.Second), now.Add(time.Hour))
	if err != nil || replay.Acquired || string(replay.Entry.ResponseBody) != "fresh" || replay.Entry.LockToken != "" {
		t.Fatalf("unexpected replay after B complete: %+v err=%v", replay, err)
	}
}

func TestValidateSQLIdentifierAndTablePrefix(t *testing.T) {
	t.Parallel()
	if err := ValidateSQLIdentifier(strings.Repeat("a", 63)); err != nil {
		t.Fatalf("expected 63-byte identifier valid, got %v", err)
	}
	if err := ValidateSQLIdentifier(strings.Repeat("a", 64)); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("expected 64-byte identifier invalid, got %v", err)
	}
	if err := ValidateTablePrefix(strings.Repeat("p", 20)); err != nil {
		t.Fatalf("expected 20-byte prefix valid, got %v", err)
	}
	if err := ValidateTablePrefix(strings.Repeat("p", 21)); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("expected 21-byte prefix invalid, got %v", err)
	}
}

func TestGenerateMonotonicID(t *testing.T) {
	t.Parallel()
	var negGen monotonicIDGen
	// Negative timestamp is clamped to 0.
	negID, err := negGen.next(time.UnixMilli(-1000))
	if err != nil || len(negID) != 32 || !strings.HasPrefix(negID, "000000000000") {
		t.Fatalf("expected clamped zero timestamp id, got %q err=%v", negID, err)
	}

	// Same millisecond burst (>4096 to exercise 12-bit sequence overflow) must remain strictly monotonic.
	var gen monotonicIDGen
	fixed := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	prev, err := gen.next(fixed)
	if err != nil {
		t.Fatalf("gen.next: %v", err)
	}
	for i := range 5000 {
		cur, err := gen.next(fixed)
		if err != nil {
			t.Fatalf("gen.next[%d]: %v", i, err)
		}
		if cur <= prev {
			t.Fatalf("IDs not strictly monotonic at i=%d: prev=%s cur=%s", i, prev, cur)
		}
		prev = cur
	}

	// Backward clock step must never jump backward.
	for i := range 100 {
		cur, err := gen.next(fixed.Add(-time.Duration(i+1) * time.Second))
		if err != nil {
			t.Fatalf("gen.next backward[%d]: %v", i, err)
		}
		if cur <= prev {
			t.Fatalf("ID jumped backward at step %d: prev=%s cur=%s", i, prev, cur)
		}
		prev = cur
	}
}

func TestRelayerShutdownCancelDoesNotDeadLetter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		pubErr error
	}{
		{"context.Canceled", context.Canceled},
		{"context.DeadlineExceeded", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clk := newFakeClock(time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC))
			store := NewMemoryStore()
			if err := store.Insert(context.Background(), Record{
				ID:          "final-1",
				Topic:       "orders.created",
				Status:      StatusPending,
				Attempts:    0,
				MaxAttempts: 1,
				AvailableAt: clk.Now(),
				CreatedAt:   clk.Now(),
			}); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			relayer, err := NewRelayer(
				store,
				publisherFunc(func(_ context.Context, _ Record) error {
					cancel()
					return tc.pubErr
				}),
				WithWorkerID("w-shutdown"),
				WithRelayerClock(clk),
			)
			if err != nil {
				t.Fatalf("NewRelayer: %v", err)
			}

			_, err = relayer.PollOnce(ctx)
			if !errors.Is(err, tc.pubErr) {
				t.Fatalf("expected %v from PollOnce, got %v", tc.pubErr, err)
			}
			rec, ok := store.Get("final-1")
			if !ok {
				t.Fatal("record missing")
			}
			if rec.Status != StatusProcessing {
				t.Fatalf("expected record left in processing for lease recovery, got status=%s", rec.Status)
			}
		})
	}
}

func TestRelayerPoisonPanicContextAndOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC))
	store := NewMemoryStore()

	// Poison message whose Attempts already exceeded MaxAttempts transitions straight to dead.
	_ = store.Insert(ctx, Record{
		ID:          "poison-1",
		Topic:       "poison",
		Status:      StatusPending,
		Attempts:    5,
		MaxAttempts: 5,
		AvailableAt: clk.Now(),
		CreatedAt:   clk.Now(),
	})

	// Panic message gets recovered and retried/dead without crashing relayer.
	_ = store.Insert(ctx, Record{
		ID:          "panic-1",
		Topic:       "panic",
		Status:      StatusPending,
		Attempts:    0,
		MaxAttempts: 1,
		AvailableAt: clk.Now(),
		CreatedAt:   clk.Now(),
	})

	var calls int
	pub := publisherFunc(func(_ context.Context, rec Record) error {
		calls++
		if rec.ID == "poison-1" {
			t.Fatal("poison message must not be published when Attempts > MaxAttempts")
		}
		if rec.ID == "panic-1" {
			panic("boom")
		}
		return nil
	})

	var errBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&errBuf, nil))
	relayer, err := NewRelayer(
		store,
		pub,
		WithRelayerClock(clk),
		WithJitter(0),
		WithLogger(logger),
		WithPollInterval(5*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewRelayer: %v", err)
	}
	if relayer.workerID == "" {
		t.Fatal("expected generated workerID")
	}

	n, err := relayer.PollOnce(ctx)
	if err != nil || n != 2 {
		t.Fatalf("PollOnce expected n=2 err=nil, got n=%d err=%v", n, err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 publish call (panic only), got %d", calls)
	}
	poison, _ := store.Get("poison-1")
	if poison.Status != StatusDead {
		t.Fatalf("expected poison-1 dead, got %s", poison.Status)
	}
	panicked, _ := store.Get("panic-1")
	if panicked.Status != StatusDead || !strings.Contains(panicked.LastError, "publisher panic: boom") {
		t.Fatalf("expected panic-1 dead with panic message, got %+v", panicked)
	}

	// Test Run with error handler and clean cancellation.
	var handled atomic.Int32
	failingStore := &errClaimStore{err: errors.New("db hiccup")}
	runRelayer, _ := NewRelayer(
		failingStore,
		pub,
		WithPollInterval(5*time.Millisecond),
		WithErrorHandler(func(error) { handled.Add(1) }),
	)
	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	runErr := runRelayer.Run(runCtx)
	if !errors.Is(runErr, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded from Run, got %v", runErr)
	}
	if handled.Load() == 0 {
		t.Fatal("expected error handler to be invoked on PollOnce errors")
	}
}

type errClaimStore struct {
	MemoryStore
	err error
}

func (e *errClaimStore) ClaimBatch(context.Context, string, int, time.Duration, time.Time) ([]Record, error) {
	return nil, e.err
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }
func (e errReader) Close() error             { return nil }

func TestHTTPIdempotencyHardening(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	var onErrCalls atomic.Int32
	handler := HTTPMiddleware(IdempotencyConfig{
		Store:                store,
		MaxBodyBytes:         16,
		MaxResponseBodyBytes: 32,
		OnError:              func(error) { onErrCalls.Add(1) },
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodTrace {
			w.WriteHeader(http.StatusContinue) // 1xx ignored by responseRecorder
		}
		w.Header().Set("Connection", "X-Custom-Hop")
		w.Header().Set("X-Custom-Hop", "drop-me")
		w.Header().Set("Date", "Sun, 27 Dec 2026 00:00:00 GMT")
		w.Header().Set("X-Keep", "yes")
		if r.URL.Query().Get("big") == "1" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("x", 64)))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	// TRACE is safe and passes through without key check.
	reqTrace := httptest.NewRequest(http.MethodTrace, "/x", nil)
	rrTrace := httptest.NewRecorder()
	handler.ServeHTTP(rrTrace, reqTrace)
	if rrTrace.Code != http.StatusCreated {
		t.Fatalf("expected TRACE passthrough 201, got %d", rrTrace.Code)
	}

	// Whitespace-only or >255-byte key returns 400.
	for _, badKey := range []string{"   ", strings.Repeat("k", 256)} {
		req := httptest.NewRequest(http.MethodPost, "/x", nil)
		req.Header.Set("Idempotency-Key", badKey)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for bad key len=%d, got %d", len(badKey), rr.Code)
		}
	}

	// Oversized request body returns 413.
	reqBig := httptest.NewRequest(http.MethodPost, "/x", bytes.NewBufferString(strings.Repeat("a", 32)))
	reqBig.Header.Set("Idempotency-Key", "k-big")
	rrBig := httptest.NewRecorder()
	handler.ServeHTTP(rrBig, reqBig)
	if rrBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", rrBig.Code)
	}

	// Timeout body read returns 408; generic body read returns 400.
	reqTimeout := httptest.NewRequest(http.MethodPost, "/x", errReader{err: context.DeadlineExceeded})
	reqTimeout.Header.Set("Idempotency-Key", "k-to")
	rrTimeout := httptest.NewRecorder()
	handler.ServeHTTP(rrTimeout, reqTimeout)
	if rrTimeout.Code != http.StatusRequestTimeout {
		t.Fatalf("expected 408 on body read timeout, got %d", rrTimeout.Code)
	}

	reqReadErr := httptest.NewRequest(http.MethodPost, "/x", errReader{err: errors.New("broken pipe")})
	reqReadErr.Header.Set("Idempotency-Key", "k-re")
	rrReadErr := httptest.NewRecorder()
	handler.ServeHTTP(rrReadErr, reqReadErr)
	if rrReadErr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on generic body read error, got %d", rrReadErr.Code)
	}

	// Query string included in hash; filtered headers on replay.
	req1 := httptest.NewRequest(http.MethodPost, "/x?a=1", bytes.NewBufferString("ok"))
	req1.Header.Set("Idempotency-Key", "k-q")
	rr1 := httptest.NewRecorder()
	handler.ServeHTTP(rr1, req1)
	if rr1.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr1.Code)
	}

	reqDiffQ := httptest.NewRequest(http.MethodPost, "/x?a=2", bytes.NewBufferString("ok"))
	reqDiffQ.Header.Set("Idempotency-Key", "k-q")
	rrDiffQ := httptest.NewRecorder()
	handler.ServeHTTP(rrDiffQ, reqDiffQ)
	if rrDiffQ.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on query string mismatch, got %d", rrDiffQ.Code)
	}

	reqReplay := httptest.NewRequest(http.MethodPost, "/x?a=1", bytes.NewBufferString("ok"))
	reqReplay.Header.Set("Idempotency-Key", "k-q")
	rrReplay := httptest.NewRecorder()
	handler.ServeHTTP(rrReplay, reqReplay)
	if rrReplay.Code != http.StatusCreated || rrReplay.Header().Get("X-Idempotent-Replayed") != "true" {
		t.Fatalf("expected replayed 201, got %d", rrReplay.Code)
	}
	if rrReplay.Header().Get("X-Keep") != "yes" ||
		rrReplay.Header().Get("X-Custom-Hop") != "" ||
		rrReplay.Header().Get("Date") != "" {
		t.Fatalf("hop-by-hop/Date headers were not filtered on replay: %+v", rrReplay.Header())
	}
	if filtered := filterHeaders(http.Header{"Set-Cookie": {"sid=secret"}, "X-Keep": {"yes"}}); filtered.Get("Set-Cookie") != "" || filtered.Get("X-Keep") != "yes" {
		t.Fatalf("filterHeaders must still strip Set-Cookie as defense-in-depth: %+v", filtered)
	}

	// Response exceeding MaxResponseBodyBytes is NOT cached and releases the key.
	reqBigResp := httptest.NewRequest(http.MethodPost, "/x?big=1", bytes.NewBufferString("ok"))
	reqBigResp.Header.Set("Idempotency-Key", "k-big-resp")
	rrBigResp := httptest.NewRecorder()
	handler.ServeHTTP(rrBigResp, reqBigResp)
	if rrBigResp.Code != http.StatusOK || len(rrBigResp.Body.Bytes()) != 64 {
		t.Fatalf("expected full 64-byte response passthrough, got code=%d len=%d", rrBigResp.Code, len(rrBigResp.Body.Bytes()))
	}
	reqBigResp2 := httptest.NewRequest(http.MethodPost, "/x?big=1", bytes.NewBufferString("ok"))
	reqBigResp2.Header.Set("Idempotency-Key", "k-big-resp")
	rrBigResp2 := httptest.NewRecorder()
	handler.ServeHTTP(rrBigResp2, reqBigResp2)
	if rrBigResp2.Header().Get("X-Idempotent-Replayed") != "" {
		t.Fatal("oversized response must not be cached")
	}
	_ = onErrCalls.Load()
}

func TestWithTxAndTxFromContext(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	if tx, ok := TxFromContext(ctx); ok || tx != nil {
		t.Fatalf("expected no tx in empty context, got (%v, %v)", tx, ok)
	}
	var nilCtx context.Context
	if tx, ok := TxFromContext(nilCtx); ok || tx != nil {
		t.Fatalf("expected no tx in nil context, got (%v, %v)", tx, ok)
	}
	if tx, ok := TxFromContext(WithTx(ctx, nil)); ok || tx != nil {
		t.Fatalf("expected untyped nil tx rejected, got (%v, %v)", tx, ok)
	}

	var typedNilDB *sql.DB
	if tx, ok := TxFromContext(WithTx(ctx, typedNilDB)); ok || tx != nil {
		t.Fatalf("expected typed-nil *sql.DB rejected, got (%v, %v)", tx, ok)
	}
	var typedNilTx *sql.Tx
	if tx, ok := TxFromContext(WithTx(ctx, typedNilTx)); ok || tx != nil {
		t.Fatalf("expected typed-nil *sql.Tx rejected, got (%v, %v)", tx, ok)
	}

	validDB := &sql.DB{}
	ctxWithValid := WithTx(ctx, validDB)
	if tx, ok := TxFromContext(ctxWithValid); !ok || tx != validDB {
		t.Fatalf("expected valid *sql.DB retained, got (%v, %v)", tx, ok)
	}
	if tx, ok := TxFromContext(WithTx(nilCtx, validDB)); !ok || tx != validDB {
		t.Fatalf("expected WithTx(nil, validDB) to normalize ctx and retain tx, got (%v, %v)", tx, ok)
	}
	if tx, ok := TxFromContext(WithTx(nilCtx, nil)); ok || tx != nil {
		t.Fatalf("expected WithTx(nil, nil) not to panic and return no tx, got (%v, %v)", tx, ok)
	}
	if tx, ok := TxFromContext(WithTx(ctxWithValid, typedNilDB)); ok || tx != nil {
		t.Fatalf("expected typed-nil WithTx to clear outer tx, got (%v, %v)", tx, ok)
	}
	if tx, ok := TxFromContext(WithTx(ctxWithValid, typedNilTx)); ok || tx != nil {
		t.Fatalf("expected typed-nil *sql.Tx WithTx to clear outer tx, got (%v, %v)", tx, ok)
	}
}

func TestHTTPIdempotencyStreamingOverflowAndBoundary(t *testing.T) {
	t.Parallel()

	// Verify responseRecorder releases its internal buffer upon overflow.
	underlying := httptest.NewRecorder()
	rec := newResponseRecorder(underlying, 10)
	rec.Header().Set("X-Stream", "yes")
	rec.WriteHeader(http.StatusCreated)
	if _, err := rec.Write([]byte("123456")); err != nil {
		t.Fatalf("chunk 1 write: %v", err)
	}
	if rec.overflowed || underlying.Body.Len() != 0 {
		t.Fatal("expected chunk 1 to stay buffered")
	}
	if _, err := rec.Write([]byte("7890ab")); err != nil {
		t.Fatalf("chunk 2 write: %v", err)
	}
	if !rec.overflowed || rec.body.Cap() != 0 {
		t.Fatalf("expected overflow and released buffer, got overflowed=%v cap=%d", rec.overflowed, rec.body.Cap())
	}
	if _, err := rec.Write([]byte("cdef")); err != nil {
		t.Fatalf("chunk 3 write: %v", err)
	}
	if underlying.Code != http.StatusCreated || underlying.Header().Get("X-Stream") != "yes" || underlying.Body.String() != "1234567890abcdef" {
		t.Fatalf("unexpected streamed output: code=%d hdr=%v body=%q", underlying.Code, underlying.Header(), underlying.Body.String())
	}

	// Verify middleware streaming overflow releases key and exact boundary is cached.
	store := NewMemoryStore()
	var calls atomic.Int32
	handler := HTTPMiddleware(IdempotencyConfig{
		Store:                store,
		MaxResponseBodyBytes: 10,
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		switch r.URL.Query().Get("mode") {
		case "overflow":
			w.Header().Set("X-Mode", "stream")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("123456"))
			_, _ = w.Write([]byte("7890ab"))
			_, _ = w.Write([]byte("cdef"))
		case "exact":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("0123456789"))
		case "panic-after-overflow":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("12345678901"))
			if n == 1 {
				panic("boom after overflow")
			}
		}
	}))

	// Multi-chunk overflow passes full response and releases key (not replayed).
	reqO1 := httptest.NewRequest(http.MethodPost, "/s?mode=overflow", nil)
	reqO1.Header.Set("Idempotency-Key", "k-overflow")
	rrO1 := httptest.NewRecorder()
	handler.ServeHTTP(rrO1, reqO1)
	if rrO1.Code != http.StatusAccepted || rrO1.Header().Get("X-Mode") != "stream" || rrO1.Body.String() != "1234567890abcdef" {
		t.Fatalf("unexpected overflow response: code=%d hdr=%v body=%q", rrO1.Code, rrO1.Header(), rrO1.Body.String())
	}
	reqO2 := httptest.NewRequest(http.MethodPost, "/s?mode=overflow", nil)
	reqO2.Header.Set("Idempotency-Key", "k-overflow")
	rrO2 := httptest.NewRecorder()
	handler.ServeHTTP(rrO2, reqO2)
	if rrO2.Header().Get("X-Idempotent-Replayed") != "" {
		t.Fatal("overflowed response must not be cached")
	}

	// Exact boundary (10 bytes == MaxResponseBodyBytes) is cached and replayed.
	reqE1 := httptest.NewRequest(http.MethodPost, "/s?mode=exact", nil)
	reqE1.Header.Set("Idempotency-Key", "k-exact")
	rrE1 := httptest.NewRecorder()
	handler.ServeHTTP(rrE1, reqE1)
	if rrE1.Code != http.StatusCreated || rrE1.Body.String() != "0123456789" {
		t.Fatalf("unexpected exact response: code=%d body=%q", rrE1.Code, rrE1.Body.String())
	}
	reqE2 := httptest.NewRequest(http.MethodPost, "/s?mode=exact", nil)
	reqE2.Header.Set("Idempotency-Key", "k-exact")
	rrE2 := httptest.NewRecorder()
	handler.ServeHTTP(rrE2, reqE2)
	if rrE2.Code != http.StatusCreated || rrE2.Header().Get("X-Idempotent-Replayed") != "true" || rrE2.Body.String() != "0123456789" {
		t.Fatalf("expected exact boundary replay, got code=%d hdr=%v body=%q", rrE2.Code, rrE2.Header(), rrE2.Body.String())
	}

	// Panic after overflow still releases lock so retry succeeds.
	calls.Store(0)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic to propagate")
			}
		}()
		reqP := httptest.NewRequest(http.MethodPost, "/s?mode=panic-after-overflow", nil)
		reqP.Header.Set("Idempotency-Key", "k-panic-overflow")
		handler.ServeHTTP(httptest.NewRecorder(), reqP)
	}()
	reqP2 := httptest.NewRequest(http.MethodPost, "/s?mode=panic-after-overflow", nil)
	reqP2.Header.Set("Idempotency-Key", "k-panic-overflow")
	rrP2 := httptest.NewRecorder()
	handler.ServeHTTP(rrP2, reqP2)
	if rrP2.Code != http.StatusOK || rrP2.Body.String() != "12345678901" {
		t.Fatalf("expected retry after panic-overflow to succeed, got code=%d body=%q", rrP2.Code, rrP2.Body.String())
	}
}

func TestRelayerShutdownReleasesUnattemptedRecords(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC))
	store := NewMemoryStore()
	for _, id := range []string{"m-1", "m-2", "m-3"} {
		_ = store.Insert(ctx, Record{
			ID:          id,
			Topic:       "orders",
			Status:      StatusPending,
			MaxAttempts: 1,
			AvailableAt: clk.Now(),
			CreatedAt:   clk.Now(),
		})
	}

	pollCtx, cancel := context.WithCancel(ctx)
	var called atomic.Int32
	pub := publisherFunc(func(pCtx context.Context, _ Record) error {
		if called.Add(1) == 1 {
			cancel()
			return pCtx.Err()
		}
		return nil
	})
	relayer, err := NewRelayer(store, pub, WithRelayerClock(clk), WithBatchSize(10), WithJitter(math.NaN()))
	if err != nil {
		t.Fatalf("NewRelayer: %v", err)
	}
	if relayer.jitter != 0 {
		t.Fatalf("expected NaN jitter normalized to 0, got %v", relayer.jitter)
	}
	_, _ = relayer.PollOnce(pollCtx)

	r1, _ := store.Get("m-1")
	if r1.Status != StatusProcessing {
		t.Fatalf("expected in-flight m-1 to stay processing, got %s", r1.Status)
	}
	for _, id := range []string{"m-2", "m-3"} {
		r, _ := store.Get(id)
		if r.Status != StatusPending || r.Attempts != 0 {
			t.Fatalf("expected unattempted %s reset to pending attempts=0, got status=%s attempts=%d", id, r.Status, r.Attempts)
		}
	}

	// Next poll publishes m-2 and m-3 cleanly without dead-lettering them.
	n, err := relayer.PollOnce(ctx)
	if err != nil || n != 2 {
		t.Fatalf("expected next poll n=2 err=nil, got n=%d err=%v", n, err)
	}
	for _, id := range []string{"m-2", "m-3"} {
		r, _ := store.Get(id)
		if r.Status != StatusPublished {
			t.Fatalf("expected %s published, got %s", id, r.Status)
		}
	}
}

func TestHTTPIdempotencyClientDisconnectAndLongScope(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	var handlerCalls atomic.Int32
	handler := HTTPMiddleware(IdempotencyConfig{Store: store})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handlerCalls.Add(1) == 1 && r.URL.Query().Get("abort") == "1" {
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("created"))
	}))

	// Canceled request returning without writing headers must release lock instead of caching 200.
	cCtx, cancel := context.WithCancel(context.Background())
	cancel()
	reqAbort := httptest.NewRequest(http.MethodPost, "/orders?abort=1", nil).WithContext(cCtx)
	reqAbort.Header.Set("Idempotency-Key", "k-abort")
	handler.ServeHTTP(httptest.NewRecorder(), reqAbort)

	reqRetry := httptest.NewRequest(http.MethodPost, "/orders?abort=1", nil)
	reqRetry.Header.Set("Idempotency-Key", "k-abort")
	rrRetry := httptest.NewRecorder()
	handler.ServeHTTP(rrRetry, reqRetry)
	if rrRetry.Code != http.StatusCreated || rrRetry.Header().Get("X-Idempotent-Replayed") != "" {
		t.Fatalf("expected fresh 201 after canceled unwritten request, got code=%d replayed=%q", rrRetry.Code, rrRetry.Header().Get("X-Idempotent-Replayed"))
	}

	// Scope > 255 bytes is normalized deterministically.
	longPath := "/" + strings.Repeat("segment/", 40)
	scope := normalizeScope("POST " + longPath)
	if len(scope) > defaultIdempotencyMaxKeyBytes || !strings.HasPrefix(scope, "sha256:") {
		t.Fatalf("unexpected normalized scope len=%d val=%q", len(scope), scope)
	}
	// Invalid UTF-8 / NUL scope is also hashed.
	if s := normalizeScope("POST /bad\x00path"); !strings.HasPrefix(s, "sha256:") {
		t.Fatalf("expected hashed scope for NUL byte, got %q", s)
	}
	// Invalid UTF-8 or CTL Idempotency-Key returns 400.
	reqBadKey := httptest.NewRequest(http.MethodPost, "/orders", nil)
	reqBadKey.Header.Set("Idempotency-Key", "bad\x7fkey")
	rrBadKey := httptest.NewRecorder()
	handler.ServeHTTP(rrBadKey, reqBadKey)
	if rrBadKey.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for CTL idempotency key, got %d", rrBadKey.Code)
	}
}

func TestHTTPIdempotencySetCookieFlushAndCopyHeaders(t *testing.T) {
	t.Parallel()
	dst := http.Header{"Vary": {"Origin"}}
	copyHeaders(dst, http.Header{"vary": {"Accept-Encoding"}})
	if vals := dst["Vary"]; len(vals) != 2 || vals[0] != "Origin" || vals[1] != "Accept-Encoding" {
		t.Fatalf("expected canonical Vary append, got %+v", dst)
	}

	store := NewMemoryStore()
	var calls atomic.Int32
	handler := HTTPMiddleware(IdempotencyConfig{Store: store})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/cookie":
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: "abc"})
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("ok"))
		case "/stream":
			f, ok := w.(http.Flusher)
			if !ok {
				http.Error(w, "no flusher", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("chunk1"))
			f.Flush()
		}
	}))

	// Set-Cookie response must release lock instead of caching cookie-less response.
	for range 2 {
		req := httptest.NewRequest(http.MethodPost, "/cookie", nil)
		req.Header.Set("Idempotency-Key", "k-cookie")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusCreated || rr.Header().Get("X-Idempotent-Replayed") != "" {
			t.Fatalf("expected uncached 201 for Set-Cookie response, got code=%d replayed=%q", rr.Code, rr.Header().Get("X-Idempotent-Replayed"))
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 fresh calls for Set-Cookie endpoint, got %d", calls.Load())
	}

	// Flusher switches to streaming pass-through and releases lock.
	reqS := httptest.NewRequest(http.MethodPost, "/stream", nil)
	reqS.Header.Set("Idempotency-Key", "k-stream")
	rrS := httptest.NewRecorder()
	handler.ServeHTTP(rrS, reqS)
	if rrS.Code != http.StatusOK || !rrS.Flushed || rrS.Body.String() != "chunk1" {
		t.Fatalf("expected flushed stream response, got code=%d flushed=%v body=%q", rrS.Code, rrS.Flushed, rrS.Body.String())
	}
	reqS2 := httptest.NewRequest(http.MethodPost, "/stream", nil)
	reqS2.Header.Set("Idempotency-Key", "k-stream")
	rrS2 := httptest.NewRecorder()
	handler.ServeHTTP(rrS2, reqS2)
	if rrS2.Header().Get("X-Idempotent-Replayed") != "" {
		t.Fatalf("expected streamed response not to be cached, got replayed=%q", rrS2.Header().Get("X-Idempotent-Replayed"))
	}
}

func TestReleasePendingLeaseFencingAndAvailableAt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC))
	store := NewMemoryStore()
	origAvail := clk.Now().Add(-time.Minute).Truncate(time.Microsecond)
	_ = store.Insert(ctx, Record{
		ID:          "m-fence",
		Topic:       "orders",
		Status:      StatusPending,
		MaxAttempts: 3,
		AvailableAt: origAvail,
		CreatedAt:   origAvail,
	})

	// Empty workerID is rejected in ClaimBatch.
	if _, err := store.ClaimBatch(ctx, "", 1, time.Second, clk.Now()); !errors.Is(err, ErrEmptyWorkerID) {
		t.Fatalf("expected ErrEmptyWorkerID, got %v", err)
	}

	batch1, err := store.ClaimBatch(ctx, "same-worker", 1, 10*time.Second, clk.Now())
	if err != nil || len(batch1) != 1 || batch1[0].LockedUntil == nil {
		t.Fatalf("ClaimBatch 1 failed: %+v err=%v", batch1, err)
	}
	staleLease := *batch1[0].LockedUntil

	// Lease expires and same workerID reclaims it.
	clk.Advance(20 * time.Second)
	batch2, err := store.ClaimBatch(ctx, "same-worker", 1, 10*time.Second, clk.Now())
	if err != nil || len(batch2) != 1 || batch2[0].LockedUntil == nil {
		t.Fatalf("ClaimBatch 2 failed: %+v err=%v", batch2, err)
	}
	if err := store.ReleasePending(ctx, "m-fence", "same-worker", staleLease); err != nil {
		t.Fatalf("ReleasePending stale: %v", err)
	}
	rec, _ := store.Get("m-fence")
	if rec.Status != StatusProcessing || rec.Attempts != 2 {
		t.Fatalf("stale release must not affect newer lease, got status=%s attempts=%d", rec.Status, rec.Attempts)
	}

	// Matching lease releases cleanly and preserves original AvailableAt.
	if err := store.ReleasePending(ctx, "m-fence", "same-worker", *batch2[0].LockedUntil); err != nil {
		t.Fatalf("ReleasePending current: %v", err)
	}
	rec, _ = store.Get("m-fence")
	if rec.Status != StatusPending || rec.Attempts != 1 || !rec.AvailableAt.Equal(origAvail) {
		t.Fatalf("expected pending attempts=1 origAvail=%v, got status=%s attempts=%d avail=%v", origAvail, rec.Status, rec.Attempts, rec.AvailableAt)
	}
}

func TestMemoryStoreSubMicrosecondAndResponseRecorderState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := NewMemoryStore()
	subMicro := time.Date(2026, 12, 28, 12, 0, 0, 700, time.UTC)
	if err := store.Insert(ctx, Record{
		ID:          "m-sub",
		Topic:       "orders",
		Status:      StatusPending,
		MaxAttempts: 3,
		AvailableAt: subMicro,
		CreatedAt:   subMicro,
	}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	claimed, err := store.ClaimBatch(ctx, "w-1", 1, 10*time.Second, subMicro)
	if err != nil || len(claimed) != 1 || claimed[0].ID != "m-sub" {
		t.Fatalf("expected sub-microsecond record claimed at same timestamp, got %+v err=%v", claimed, err)
	}

	// Failed Hijack must not mark responseRecorder overflowed so fallback write preserves headers/status.
	rr := httptest.NewRecorder()
	fh := &failingHijackWriter{ResponseWriter: rr, err: errors.New("hijack unsupported")}
	rec := &responseRecorder{w: fh, headers: make(http.Header), maxBodyBytes: 64}
	rec.Header().Set("X-Custom", "yes")
	rec.WriteHeader(http.StatusAccepted)
	if _, _, err := rec.Hijack(); err == nil {
		t.Fatal("expected Hijack error")
	}
	if rec.overflowed {
		t.Fatal("failed Hijack must not set overflowed")
	}
	if _, err := rec.Write([]byte("fallback")); err != nil {
		t.Fatalf("fallback Write: %v", err)
	}
	if rec.body.String() != "fallback" || rec.status != http.StatusAccepted || rec.headers.Get("X-Custom") != "yes" {
		t.Fatalf("unexpected recorder state after failed Hijack: status=%d body=%q headers=%+v", rec.status, rec.body.String(), rec.headers)
	}

	// Flush must lock wroteHeader so subsequent WriteHeader does not alter status.
	rrF := httptest.NewRecorder()
	recF := &responseRecorder{w: rrF, headers: make(http.Header), maxBodyBytes: 64}
	recF.Flush()
	recF.WriteHeader(http.StatusTeapot)
	if !recF.wroteHeader || recF.statusCode() != http.StatusOK || rrF.Code != http.StatusOK {
		t.Fatalf("expected Flush to lock status 200, got wroteHeader=%v status=%d rrCode=%d", recF.wroteHeader, recF.statusCode(), rrF.Code)
	}
}

type failingHijackWriter struct {
	http.ResponseWriter
	err error
}

func (w *failingHijackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, w.err
}

func TestRound3OutboxAndIdempotencyFixes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Cross-method / cross-path replay under custom ScopeFunc must return 422.
	store := NewMemoryStore()
	handler := HTTPMiddleware(IdempotencyConfig{
		Store:     store,
		ScopeFunc: func(*http.Request) string { return "tenant-1" },
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	}))
	r1 := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(`{"id":1}`))
	r1.Header.Set("Idempotency-Key", "shared-key")
	rr1 := httptest.NewRecorder()
	handler.ServeHTTP(rr1, r1)
	if rr1.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr1.Code)
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodDelete, "/orders"},
		{http.MethodPost, "/refunds"},
	} {
		r := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(`{"id":1}`))
		r.Header.Set("Idempotency-Key", "shared-key")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, r)
		if rr.Code != http.StatusUnprocessableEntity {
			t.Fatalf("expected 422 for %s %s with same tenant key/body, got %d", tc.method, tc.path, rr.Code)
		}
	}

	// PruneOutbox(T) must not delete a record published at T even when T has nanoseconds.
	pubTime := time.Date(2026, 12, 28, 12, 0, 0, 789, time.UTC)
	_ = store.Insert(ctx, Record{
		ID:          "m-exact",
		Topic:       "orders",
		Status:      StatusPending,
		MaxAttempts: 3,
		AvailableAt: pubTime,
		CreatedAt:   pubTime,
	})
	claimed, _ := store.ClaimBatch(ctx, "w1", 1, 10*time.Second, pubTime)
	if err := store.MarkPublished(ctx, "m-exact", "w1", pubTime); err != nil {
		t.Fatalf("MarkPublished: %v", err)
	}
	if n, err := store.PruneOutbox(ctx, pubTime, 10); err != nil || n != 0 {
		t.Fatalf("expected 0 pruned for exact timestamp T, got n=%d err=%v", n, err)
	}

	// Fenced MarkPublishedFenced / MarkFailedFenced ignore stale lease token.
	_ = store.Insert(ctx, Record{
		ID:          "m-fenced-mark",
		Topic:       "orders",
		Status:      StatusPending,
		MaxAttempts: 3,
		AvailableAt: pubTime,
		CreatedAt:   pubTime,
	})
	b1, _ := store.ClaimBatch(ctx, "w-same", 1, 5*time.Second, pubTime)
	staleUntil := *b1[0].LockedUntil
	b2, _ := store.ClaimBatch(ctx, "w-same", 1, 5*time.Second, pubTime.Add(10*time.Second))
	if len(b2) != 1 {
		t.Fatalf("expected reclaim, got %+v", b2)
	}
	_ = store.MarkPublishedFenced(ctx, "m-fenced-mark", "w-same", staleUntil, pubTime.Add(11*time.Second))
	_ = store.MarkFailedFenced(ctx, "m-fenced-mark", "w-same", "stale err", staleUntil, pubTime.Add(time.Minute), true)
	got, _ := store.Get("m-fenced-mark")
	if got.Status != StatusProcessing {
		t.Fatalf("stale fenced mark mutated newer lease: status=%s", got.Status)
	}
	_ = claimed

	// MemoryStore.ClaimBatch orders expired leases by (LockedUntil, ID).
	base := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)
	lEarly := base.Add(-20 * time.Second)
	lLate := base.Add(-5 * time.Second)
	stOrd := NewMemoryStore()
	_ = stOrd.Insert(ctx, Record{ID: "late-lease", Status: StatusProcessing, AvailableAt: base.Add(-time.Hour), LockedUntil: &lLate, LockedBy: "w", CreatedAt: base})
	_ = stOrd.Insert(ctx, Record{ID: "early-lease", Status: StatusProcessing, AvailableAt: base.Add(-time.Minute), LockedUntil: &lEarly, LockedBy: "w", CreatedAt: base})
	ordBatch, err := stOrd.ClaimBatch(ctx, "w2", 1, 10*time.Second, base)
	if err != nil || len(ordBatch) != 1 || ordBatch[0].ID != "early-lease" {
		t.Fatalf("expected expired lease ordering by LockedUntil (early-lease), got %+v err=%v", ordBatch, err)
	}

	// responseRecorder implements Unwrap and rejects non-empty body on 204.
	rr := httptest.NewRecorder()
	rec := &responseRecorder{w: rr, headers: make(http.Header), maxBodyBytes: 64}
	if rec.Unwrap() != rr {
		t.Fatal("expected Unwrap to return underlying ResponseWriter")
	}
	rec.WriteHeader(http.StatusNoContent)
	if _, err := rec.Write([]byte("nope")); !errors.Is(err, http.ErrBodyNotAllowed) {
		t.Fatalf("expected http.ErrBodyNotAllowed for 204 write, got %v", err)
	}
}
