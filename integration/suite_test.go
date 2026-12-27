package integration

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/outbox/core"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

type publisherFunc func(context.Context, core.Record) error

func (f publisherFunc) Publish(ctx context.Context, rec core.Record) error {
	return f(ctx, rec)
}

func runStoreSuite(
	t *testing.T,
	db *sql.DB,
	outboxStore core.OutboxStore,
	inboxStore core.InboxStore,
	idemStore core.IdempotencyStore,
	reset func(t *testing.T),
) {
	t.Helper()
	ctx := context.Background()

	t.Run("TxRollbackAndCommit", func(t *testing.T) {
		reset(t)
		ob, err := core.NewOutbox(outboxStore)
		if err != nil {
			t.Fatalf("NewOutbox: %v", err)
		}

		// Rollback must discard the outbox message.
		tx1, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx rollback: %v", err)
		}
		if _, err := ob.Publish(core.WithTx(ctx, tx1), core.Message{
			Topic:   "shipment.rollback",
			Payload: []byte(`{"rollback":true}`),
		}); err != nil {
			t.Fatalf("Publish rollback: %v", err)
		}
		if err := tx1.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}

		// Commit must persist the outbox message.
		tx2, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx commit: %v", err)
		}
		wantID, err := ob.Publish(core.WithTx(ctx, tx2), core.Message{
			Topic:        "shipment.committed",
			AggregateKey: "shp-1",
			Payload:      []byte(`{"committed":true}`),
			Headers:      map[string]string{"traceparent": "00-it-1"},
		})
		if err != nil {
			t.Fatalf("Publish commit: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		var got []core.Record
		relayer, err := core.NewRelayer(outboxStore, publisherFunc(func(_ context.Context, rec core.Record) error {
			got = append(got, rec)
			return nil
		}))
		if err != nil {
			t.Fatalf("NewRelayer: %v", err)
		}

		n, err := relayer.PollOnce(ctx)
		if err != nil {
			t.Fatalf("PollOnce: %v", err)
		}
		if n != 1 || len(got) != 1 || got[0].ID != wantID {
			t.Fatalf("expected only committed record %s, got n=%d records=%+v", wantID, n, got)
		}
		if got[0].Headers["traceparent"] != "00-it-1" {
			t.Fatalf("expected traceparent header preserved, got %+v", got[0].Headers)
		}
	})

	t.Run("SkipLockedMultiWorker", func(t *testing.T) {
		reset(t)
		const totalMessages = 60
		ob, err := core.NewOutbox(outboxStore)
		if err != nil {
			t.Fatalf("NewOutbox: %v", err)
		}
		for i := range totalMessages {
			if _, err := ob.Publish(ctx, core.Message{
				Topic:        "shipment.batch",
				AggregateKey: fmt.Sprintf("shp-%d", i),
				Payload:      []byte(fmt.Sprintf(`{"i":%d}`, i)),
			}); err != nil {
				t.Fatalf("Publish %d: %v", i, err)
			}
		}

		var mu sync.Mutex
		delivered := make(map[string]int, totalMessages)

		const workers = 5
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := range workers {
			go func(id int) {
				defer wg.Done()
				relayer, err := core.NewRelayer(
					outboxStore,
					publisherFunc(func(_ context.Context, rec core.Record) error {
						mu.Lock()
						delivered[rec.ID]++
						mu.Unlock()
						return nil
					}),
					core.WithWorkerID(fmt.Sprintf("worker-%d", id)),
					core.WithBatchSize(5),
					core.WithLeaseDuration(30*time.Second),
				)
				if err != nil {
					t.Errorf("NewRelayer: %v", err)
					return
				}
				for {
					n, err := relayer.PollOnce(ctx)
					if err != nil {
						t.Errorf("worker %d PollOnce: %v", id, err)
						return
					}
					if n == 0 {
						return
					}
				}
			}(w)
		}
		wg.Wait()

		if len(delivered) != totalMessages {
			t.Fatalf("expected %d unique delivered messages, got %d", totalMessages, len(delivered))
		}
		for id, count := range delivered {
			if count != 1 {
				t.Fatalf("message %s delivered %d times (expected 1)", id, count)
			}
		}
	})

	t.Run("DLQAndPrune", func(t *testing.T) {
		reset(t)
		past := time.Now().UTC().Add(-2 * time.Hour)
		ob, err := core.NewOutbox(outboxStore, core.WithOutboxClock(fixedClock{now: past}))
		if err != nil {
			t.Fatalf("NewOutbox: %v", err)
		}

		if _, err := ob.Publish(ctx, core.Message{
			Topic:       "ok.event",
			Payload:     []byte(`{}`),
			MaxAttempts: 2,
		}); err != nil {
			t.Fatalf("Publish ok: %v", err)
		}
		if _, err := ob.Publish(ctx, core.Message{
			Topic:       "fail.event",
			Payload:     []byte(`{}`),
			MaxAttempts: 2,
		}); err != nil {
			t.Fatalf("Publish fail: %v", err)
		}

		pub := publisherFunc(func(_ context.Context, rec core.Record) error {
			if rec.Topic == "fail.event" {
				return errors.New("permanent failure")
			}
			return nil
		})
		relayer, err := core.NewRelayer(
			outboxStore,
			pub,
			core.WithRelayerClock(fixedClock{now: past}),
			core.WithBackoff(time.Millisecond, time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewRelayer: %v", err)
		}

		if _, err := relayer.PollOnce(ctx); err != nil {
			t.Fatalf("PollOnce 1: %v", err)
		}
		// Second poll claims only fail.event (after 1ms backoff).
		relayer2, _ := core.NewRelayer(
			outboxStore,
			pub,
			core.WithRelayerClock(fixedClock{now: past.Add(time.Second)}),
			core.WithBackoff(time.Millisecond, time.Millisecond),
		)
		if n, err := relayer2.PollOnce(ctx); err != nil || n != 1 {
			t.Fatalf("PollOnce 2 expected n=1, got n=%d err=%v", n, err)
		}

		// Third poll claims 0 because fail.event is now dead and ok.event is published.
		relayer3, _ := core.NewRelayer(
			outboxStore,
			pub,
			core.WithRelayerClock(fixedClock{now: past.Add(time.Minute)}),
		)
		if n, err := relayer3.PollOnce(ctx); err != nil || n != 0 {
			t.Fatalf("PollOnce 3 expected n=0, got n=%d err=%v", n, err)
		}

		deleted, err := outboxStore.PruneOutbox(ctx, time.Now().UTC().Add(-time.Hour), 100)
		if err != nil || deleted != 1 {
			t.Fatalf("Prune expected deleted=1, got %d err=%v", deleted, err)
		}
	})

	t.Run("InboxConcurrentDeduplication", func(t *testing.T) {
		reset(t)
		inbox, err := core.NewInbox(inboxStore)
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}

		var runs atomic.Int32
		const goroutines = 10
		var wg sync.WaitGroup
		wg.Add(goroutines)
		for range goroutines {
			go func() {
				defer wg.Done()
				executed, err := inbox.Process(ctx, "billing-service", "evt-1", "shipment.delivered", func(context.Context) error {
					runs.Add(1)
					return nil
				})
				if err != nil {
					t.Errorf("Process: %v", err)
				}
				_ = executed
			}()
		}
		wg.Wait()

		if got := runs.Load(); got != 1 {
			t.Fatalf("expected inbox callback to execute exactly once, got %d", got)
		}
	})

	t.Run("InboxTransactionalConcurrentDedup", func(t *testing.T) {
		reset(t)
		inbox, err := core.NewInbox(inboxStore)
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}

		var runs atomic.Int32
		const goroutines = 10
		var wg sync.WaitGroup
		wg.Add(goroutines)
		for range goroutines {
			go func() {
				defer wg.Done()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Errorf("BeginTx: %v", err)
					return
				}
				txCtx := core.WithTx(ctx, tx)
				if _, err := inbox.Process(txCtx, "billing-tx", "evt-tx-1", "shipment.delivered", func(context.Context) error {
					runs.Add(1)
					return nil
				}); err != nil {
					_ = tx.Rollback()
					t.Errorf("Process in tx: %v", err)
					return
				}
				if err := tx.Commit(); err != nil {
					t.Errorf("Commit: %v", err)
				}
			}()
		}
		wg.Wait()

		if got := runs.Load(); got != 1 {
			t.Fatalf("expected transactional inbox callback to execute exactly once, got %d", got)
		}
	})

	t.Run("IdempotencyConcurrentRaceAndReplay", func(t *testing.T) {
		reset(t)
		var handlerCalls atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})

		handler := core.HTTPMiddleware(core.IdempotencyConfig{
			Store:        idemStore,
			TTL:          time.Hour,
			LockDuration: 30 * time.Second,
		})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if handlerCalls.Add(1) == 1 {
				close(started)
				<-release
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"shipment_id":"shp-it"}`))
		}))

		const total = 20
		statuses := make([]int, total)
		var wg sync.WaitGroup
		wg.Add(total)
		for i := range total {
			go func(idx int) {
				defer wg.Done()
				req := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":1000}`))
				req.Header.Set("Idempotency-Key", "it-race-key")
				rr := httptest.NewRecorder()
				handler.ServeHTTP(rr, req)
				statuses[idx] = rr.Code
			}(i)
		}

		<-started
		time.Sleep(25 * time.Millisecond)
		close(release)
		wg.Wait()

		if got := handlerCalls.Load(); got != 1 {
			t.Fatalf("expected handler to execute once, got %d", got)
		}
		var created int
		for i, code := range statuses {
			if code == http.StatusCreated {
				created++
				continue
			}
			if code != http.StatusConflict {
				t.Fatalf("goroutine %d got unexpected status %d", i, code)
			}
		}
		if created < 1 {
			t.Fatalf("expected at least 1 created response, got %d", created)
		}

		// Replay returns cached 201.
		reqReplay := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":1000}`))
		reqReplay.Header.Set("Idempotency-Key", "it-race-key")
		rrReplay := httptest.NewRecorder()
		handler.ServeHTTP(rrReplay, reqReplay)
		if rrReplay.Code != http.StatusCreated || rrReplay.Header().Get("X-Idempotent-Replayed") != "true" {
			t.Fatalf("expected replayed 201, got code=%d replayed=%q", rrReplay.Code, rrReplay.Header().Get("X-Idempotent-Replayed"))
		}

		// Different payload returns 422.
		reqBad := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":9999}`))
		reqBad.Header.Set("Idempotency-Key", "it-race-key")
		rrBad := httptest.NewRecorder()
		handler.ServeHTTP(rrBad, reqBad)
		if rrBad.Code != http.StatusUnprocessableEntity {
			t.Fatalf("expected 422 on payload mismatch, got %d", rrBad.Code)
		}

		// 5xx is never cached; retry succeeds.
		var flakyCalls atomic.Int32
		flaky := core.HTTPMiddleware(core.IdempotencyConfig{
			Store: idemStore,
		})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if flakyCalls.Add(1) == 1 {
				http.Error(w, "temp", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))

		r1 := httptest.NewRequest(http.MethodPost, "/api/v1/pay", bytes.NewBufferString(`{"id":"1"}`))
		r1.Header.Set("Idempotency-Key", "it-5xx-key")
		w1 := httptest.NewRecorder()
		flaky.ServeHTTP(w1, r1)
		if w1.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", w1.Code)
		}

		r2 := httptest.NewRequest(http.MethodPost, "/api/v1/pay", bytes.NewBufferString(`{"id":"1"}`))
		r2.Header.Set("Idempotency-Key", "it-5xx-key")
		w2 := httptest.NewRecorder()
		flaky.ServeHTTP(w2, r2)
		if w2.Code != http.StatusOK || flakyCalls.Load() != 2 {
			t.Fatalf("expected 200 after retry with 2 calls, got code=%d calls=%d", w2.Code, flakyCalls.Load())
		}
	})
}
