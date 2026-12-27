package core

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
