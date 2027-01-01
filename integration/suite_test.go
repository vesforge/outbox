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

	t.Run("DeadLetterRequeueAndPrune", func(t *testing.T) {
		reset(t)
		dl, ok := outboxStore.(core.OutboxDeadLetterStore)
		if !ok {
			t.Fatal("expected outboxStore to implement OutboxDeadLetterStore")
		}
		base := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
		ob, err := core.NewOutbox(outboxStore, core.WithOutboxClock(fixedClock{now: base}))
		if err != nil {
			t.Fatalf("NewOutbox: %v", err)
		}
		idRequeue, err := ob.Publish(ctx, core.Message{Topic: "dlq.requeue", Payload: []byte(`{"op":"requeue"}`), MaxAttempts: 1})
		if err != nil {
			t.Fatalf("Publish requeue: %v", err)
		}
		idPrune, err := ob.Publish(ctx, core.Message{Topic: "dlq.prune", Payload: []byte(`{"op":"prune"}`), MaxAttempts: 1})
		if err != nil {
			t.Fatalf("Publish prune: %v", err)
		}

		// RequeueDead on pending record must return ErrRecordNotFound.
		if err := dl.RequeueDead(ctx, idRequeue, base); !errors.Is(err, core.ErrRecordNotFound) {
			t.Fatalf("expected ErrRecordNotFound for pending record, got %v", err)
		}

		// Drive both records to dead.
		failRelayer, err := core.NewRelayer(
			outboxStore,
			publisherFunc(func(context.Context, core.Record) error { return errors.New("boom") }),
			core.WithRelayerClock(fixedClock{now: base}),
		)
		if err != nil {
			t.Fatalf("NewRelayer: %v", err)
		}
		if n, err := failRelayer.PollOnce(ctx); err != nil || n != 2 {
			t.Fatalf("PollOnce fail expected n=2, got n=%d err=%v", n, err)
		}

		// Requeue idRequeue and verify it publishes cleanly with attempts reset.
		if err := dl.RequeueDead(ctx, idRequeue, base.Add(time.Minute)); err != nil {
			t.Fatalf("RequeueDead: %v", err)
		}
		var published []core.Record
		okRelayer, err := core.NewRelayer(
			outboxStore,
			publisherFunc(func(_ context.Context, rec core.Record) error {
				published = append(published, rec)
				return nil
			}),
			core.WithRelayerClock(fixedClock{now: base.Add(2 * time.Minute)}),
		)
		if err != nil {
			t.Fatalf("NewRelayer ok: %v", err)
		}
		if n, err := okRelayer.PollOnce(ctx); err != nil || n != 1 || len(published) != 1 || published[0].ID != idRequeue || published[0].Attempts != 1 {
			t.Fatalf("expected requeued %s published with attempts=1, got n=%d published=%+v err=%v", idRequeue, n, published, err)
		}

		// PruneDead deletes only the remaining dead record (idPrune).
		deleted, err := dl.PruneDead(ctx, base.Add(time.Hour), 0)
		if err != nil || deleted != 1 {
			t.Fatalf("PruneDead expected 1, got %d err=%v", deleted, err)
		}
		if err := dl.RequeueDead(ctx, idPrune, base); !errors.Is(err, core.ErrRecordNotFound) {
			t.Fatalf("expected pruned dead record not found, got %v", err)
		}
	})

	t.Run("FencedMarksReleaseAndExpiredLeaseReclaim", func(t *testing.T) {
		reset(t)
		fenced, ok := outboxStore.(core.OutboxFencedStore)
		if !ok {
			t.Fatal("expected outboxStore to implement OutboxFencedStore")
		}
		releaser, ok := outboxStore.(core.OutboxReleaseStore)
		if !ok {
			t.Fatal("expected outboxStore to implement OutboxReleaseStore")
		}

		base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
		ob, err := core.NewOutbox(outboxStore, core.WithOutboxClock(fixedClock{now: base}))
		if err != nil {
			t.Fatalf("NewOutbox: %v", err)
		}
		if _, err := ob.Publish(ctx, core.Message{ID: "dup-it-1", Topic: "fence.event", Payload: []byte(`{}`)}); err != nil {
			t.Fatalf("Publish 1: %v", err)
		}
		if _, err := ob.Publish(ctx, core.Message{ID: "dup-it-1", Topic: "fence.event", Payload: []byte(`{}`)}); !errors.Is(err, core.ErrDuplicateMessageID) {
			t.Fatalf("expected ErrDuplicateMessageID, got %v", err)
		}

		// Claim, let lease expire, reclaim with same workerID -> stale fenced mark/release must be ignored.
		b1, err := outboxStore.ClaimBatch(ctx, "same-worker", 10, 10*time.Second, base)
		if err != nil || len(b1) != 1 || b1[0].LockedUntil == nil {
			t.Fatalf("ClaimBatch 1: len=%d err=%v", len(b1), err)
		}
		staleLease := *b1[0].LockedUntil

		b2, err := outboxStore.ClaimBatch(ctx, "same-worker", 10, 10*time.Second, base.Add(20*time.Second))
		if err != nil || len(b2) != 1 || b2[0].LockedUntil == nil || b2[0].Attempts != 2 {
			t.Fatalf("ClaimBatch 2 reclaim: recs=%+v err=%v", b2, err)
		}
		currentLease := *b2[0].LockedUntil

		if err := fenced.MarkPublishedFenced(ctx, "dup-it-1", "same-worker", staleLease, base.Add(21*time.Second)); err != nil {
			t.Fatalf("MarkPublishedFenced stale: %v", err)
		}
		if err := fenced.MarkFailedFenced(ctx, "dup-it-1", "same-worker", "stale", staleLease, base.Add(time.Minute), true); err != nil {
			t.Fatalf("MarkFailedFenced stale: %v", err)
		}
		if err := releaser.ReleasePending(ctx, "dup-it-1", "same-worker", staleLease); err != nil {
			t.Fatalf("ReleasePending stale: %v", err)
		}

		// Matching ReleasePending returns record to pending with decremented attempts and preserved available_at.
		if err := releaser.ReleasePending(ctx, "dup-it-1", "same-worker", currentLease); err != nil {
			t.Fatalf("ReleasePending current: %v", err)
		}
		b3, err := outboxStore.ClaimBatch(ctx, "same-worker", 10, 10*time.Second, base.Add(25*time.Second))
		if err != nil || len(b3) != 1 || b3[0].Attempts != 2 || !b3[0].AvailableAt.Equal(base) {
			t.Fatalf("expected released record reclaimed with attempts=2 available_at=%v, got %+v err=%v", base, b3, err)
		}
		if err := fenced.MarkPublishedFenced(ctx, "dup-it-1", "same-worker", *b3[0].LockedUntil, base.Add(26*time.Second)); err != nil {
			t.Fatalf("MarkPublishedFenced current: %v", err)
		}
		b4, err := outboxStore.ClaimBatch(ctx, "same-worker", 10, 10*time.Second, base.Add(time.Hour))
		if err != nil || len(b4) != 0 {
			t.Fatalf("expected published record not reclaimable, got %+v err=%v", b4, err)
		}
	})

	t.Run("PruneInboxAndIdempotency", func(t *testing.T) {
		reset(t)
		base := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
		if ok, err := inboxStore.RecordIfAbsent(ctx, "grp-prune", "m-old", "t", base, base.Add(time.Minute)); err != nil || !ok {
			t.Fatalf("RecordIfAbsent: ok=%v err=%v", ok, err)
		}
		if n, err := inboxStore.PruneInbox(ctx, base.Add(time.Hour), 0); err != nil || n != 1 {
			t.Fatalf("PruneInbox expected 1, got %d err=%v", n, err)
		}

		if res, err := idemStore.Acquire(ctx, "POST /prune", "k-old", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", base, base.Add(time.Minute), base.Add(2*time.Minute)); err != nil || !res.Acquired {
			t.Fatalf("Acquire: res=%+v err=%v", res, err)
		}
		if n, err := idemStore.PruneIdempotency(ctx, base.Add(time.Hour), 0); err != nil || n != 1 {
			t.Fatalf("PruneIdempotency expected 1, got %d err=%v", n, err)
		}
	})
}
