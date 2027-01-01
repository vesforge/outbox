package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type loopStore struct {
	OutboxStore
	claims    atomic.Int32
	failMarks bool
	markErr   error
}

func (s *loopStore) ClaimBatch(ctx context.Context, w string, limit int, lease time.Duration, now time.Time) ([]Record, error) {
	s.claims.Add(1)
	return s.OutboxStore.ClaimBatch(ctx, w, limit, lease, now)
}

func (s *loopStore) MarkPublished(ctx context.Context, id, w string, at time.Time) error {
	if s.markErr != nil {
		return s.markErr
	}
	if s.failMarks {
		return errors.New("mark failed")
	}
	return s.OutboxStore.MarkPublished(ctx, id, w, at)
}

func (s *loopStore) MarkFailed(ctx context.Context, id, w, msg string, next time.Time, dead bool) error {
	if s.markErr != nil {
		return s.markErr
	}
	if s.failMarks {
		return errors.New("mark failed")
	}
	return s.OutboxStore.MarkFailed(ctx, id, w, msg, next, dead)
}

func seed(t *testing.T, store OutboxStore, n int) {
	t.Helper()
	ob, _ := NewOutbox(store)
	for i := 0; i < n; i++ {
		if _, err := ob.Publish(context.Background(), Message{Topic: "t", Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelayerRunFullBatchContinuesImmediatelyOnlyWithoutError(t *testing.T) {
	t.Run("clean full batches loop without waiting", func(t *testing.T) {
		store := &loopStore{OutboxStore: NewMemoryStore()}
		seed(t, store, 6)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error { return nil }),
			WithBatchSize(2), WithPollInterval(time.Hour))
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		deadline := time.Now().Add(5 * time.Second)
		for store.claims.Load() < 4 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		<-done
		if store.claims.Load() < 4 {
			t.Fatalf("expected immediate re-poll on full batches, claims=%d", store.claims.Load())
		}
	})

	t.Run("full batch with error waits for poll interval", func(t *testing.T) {
		store := &loopStore{OutboxStore: NewMemoryStore(), failMarks: true}
		seed(t, store, 6)
		var mu sync.Mutex
		var reported []error
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error { return nil }),
			WithBatchSize(2), WithPollInterval(time.Hour),
			WithErrorHandler(func(err error) { mu.Lock(); reported = append(reported, err); mu.Unlock() }))
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		time.Sleep(150 * time.Millisecond)
		cancel()
		<-done
		if got := store.claims.Load(); got != 1 {
			t.Fatalf("expected a single claim before waiting, got %d", got)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reported) == 0 {
			t.Fatal("expected mark errors to be reported")
		}
	})
}

func TestRelayerRunReportsNonContextErrorWhenContextDone(t *testing.T) {
	store := &loopStore{OutboxStore: NewMemoryStore(), failMarks: true}
	seed(t, store, 1)
	ctx, cancel := context.WithCancel(context.Background())
	var reported []error
	r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error {
		cancel()
		return nil
	}), WithErrorHandler(func(err error) { reported = append(reported, err) }))
	if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(reported) != 1 || reported[0].Error() != "mark failed" {
		t.Fatalf("expected the non-context mark error to be reported, got %v", reported)
	}
}

func TestRelayerRunReportsMarkDeadlineExceeded(t *testing.T) {
	t.Run("live relayer reports mark DeadlineExceeded", func(t *testing.T) {
		store := &loopStore{OutboxStore: NewMemoryStore(), markErr: context.DeadlineExceeded}
		seed(t, store, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var reported []error
		r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error { return nil }),
			WithPollInterval(time.Hour),
			WithErrorHandler(func(err error) {
				reported = append(reported, err)
				cancel()
			}))
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if len(reported) != 1 || !errors.Is(reported[0], context.DeadlineExceeded) {
			t.Fatalf("expected mark DeadlineExceeded to be reported, got %v", reported)
		}
	})

	t.Run("canceled shutdown still reports mark DeadlineExceeded", func(t *testing.T) {
		store := &loopStore{OutboxStore: NewMemoryStore(), markErr: context.DeadlineExceeded}
		seed(t, store, 1)
		ctx, cancel := context.WithCancel(context.Background())
		var reported []error
		r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error {
			cancel()
			return nil
		}), WithErrorHandler(func(err error) { reported = append(reported, err) }))
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if len(reported) != 1 || !errors.Is(reported[0], context.DeadlineExceeded) {
			t.Fatalf("expected mark DeadlineExceeded during shutdown to be reported, got %v", reported)
		}
	})
}

func TestMemoryStoreDeadLetterRequeueAndPrune(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	ob, _ := NewOutbox(store, WithOutboxClock(clock))
	id, _ := ob.Publish(context.Background(), Message{Topic: "t", MaxAttempts: 1})
	r, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error { return errors.New("nope") }), WithRelayerClock(clock))
	if _, err := r.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Get(id); rec.Status != StatusDead {
		t.Fatalf("expected dead, got %s", rec.Status)
	}

	var dl OutboxDeadLetterStore = store
	if err := dl.RequeueDead(context.Background(), "missing", clock.Now()); !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound, got %v", err)
	}
	if err := dl.RequeueDead(context.Background(), id, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Get(id); rec.Status != StatusPending || rec.Attempts != 0 {
		t.Fatalf("unexpected requeued record: %+v", rec)
	}
	if err := dl.RequeueDead(context.Background(), id, clock.Now()); !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("pending record must not be requeueable, got %v", err)
	}

	if _, err := r.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	n, err := dl.PruneDead(context.Background(), clock.Now().Add(time.Hour), 0)
	if err != nil || n != 1 {
		t.Fatalf("PruneDead = %d, %v", n, err)
	}
	if _, ok := store.Get(id); ok {
		t.Fatal("expected record pruned")
	}
}
