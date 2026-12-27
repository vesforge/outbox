package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vesforge/outbox/core"
)

type recordedQuery struct {
	query string
	args  []driver.NamedValue
	inTx  bool
}

type mockDBState struct {
	mu      sync.Mutex
	queries []recordedQuery
	execFn  func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error)
	queryFn func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error)
}

func newMockSQLDB(t *testing.T, state *mockDBState) *sql.DB {
	t.Helper()
	db := sql.OpenDB(&mockConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type mockConnector struct {
	state *mockDBState
}

func (c *mockConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockConn{state: c.state}, nil
}

func (c *mockConnector) Driver() driver.Driver { return nil }

type mockConn struct {
	state *mockDBState
	inTx  bool
}

func (c *mockConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *mockConn) Close() error                        { return nil }
func (c *mockConn) Begin() (driver.Tx, error) {
	c.inTx = true
	return &mockTx{conn: c}, nil
}
func (c *mockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.inTx = true
	return &mockTx{conn: c}, nil
}

func (c *mockConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, recordedQuery{query: query, args: args, inTx: c.inTx})
	fn := c.state.execFn
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args, c.inTx)
	}
	return driver.RowsAffected(1), nil
}

func (c *mockConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, recordedQuery{query: query, args: args, inTx: c.inTx})
	fn := c.state.queryFn
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args, c.inTx)
	}
	return &mockRows{}, nil
}

type mockTx struct {
	conn *mockConn
}

func (t *mockTx) Commit() error   { t.conn.inTx = false; return nil }
func (t *mockTx) Rollback() error { t.conn.inTx = false; return nil }

type mockRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *mockRows) Columns() []string { return r.cols }
func (r *mockRows) Close() error      { return nil }
func (r *mockRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestNewValidationAndTablePrefix(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("expected ErrNilDB, got %v", err)
	}

	db := newMockSQLDB(t, &mockDBState{})
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier, got %v", err)
	}

	store, err := New(db, WithTablePrefix("logi"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("outbox_messages"); got != "logi_outbox_messages" {
		t.Fatalf("unexpected tableName: %s", got)
	}
}

func TestMigrateSplitsStatementsAndAppliesPrefix(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)
	store, err := New(db, WithTablePrefix("logi_"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(state.queries) != 3 {
		t.Fatalf("expected 3 separate DDL statements, got %d", len(state.queries))
	}
	if !strings.Contains(state.queries[0].query, "logi_outbox_messages") {
		t.Fatalf("expected prefixed outbox table, got: %s", state.queries[0].query)
	}
	if !strings.Contains(state.queries[1].query, "logi_inbox_messages") {
		t.Fatalf("expected prefixed inbox table, got: %s", state.queries[1].query)
	}
	if !strings.Contains(state.queries[2].query, "logi_idempotency_keys") {
		t.Fatalf("expected prefixed idempotency table, got: %s", state.queries[2].query)
	}
}

func TestOutboxInsertTxAndClaimBatch(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	state := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
			if !inTx {
				t.Fatal("expected ClaimBatch SELECT to run inside transaction")
			}
			if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
				t.Fatalf("expected FOR UPDATE SKIP LOCKED, got: %s", query)
			}
			return &mockRows{
				cols: []string{
					"id", "topic", "aggregate_key", "payload", "headers",
					"status", "attempts", "max_attempts", "available_at",
					"locked_until", "locked_by", "last_error", "created_at", "published_at",
				},
				data: [][]driver.Value{
					{
						"msg-1", "shipment.created", "shp-1", []byte(`{"id":"1"}`), []byte(`{"traceparent":"00-1"}`),
						"pending", int64(0), int64(5), now,
						nil, "", "", now, nil,
					},
					{
						"msg-2", "shipment.dispatched", "shp-1", []byte(`{"id":"1"}`), []byte(`{}`),
						"pending", int64(0), int64(5), now,
						nil, "", "", now, nil,
					},
				},
			}, nil
		},
	}

	db := newMockSQLDB(t, state)
	store, err := New(db)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	ob := store.Outbox()
	if err := ob.Insert(core.WithTx(context.Background(), tx), core.Record{
		ID:          "msg-1",
		Topic:       "shipment.created",
		Payload:     []byte(`{"id":"1"}`),
		Status:      core.StatusPending,
		MaxAttempts: 5,
		AvailableAt: now,
		CreatedAt:   now,
	}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if !state.queries[0].inTx {
		t.Fatal("expected Insert to run in context tx")
	}

	recs, err := ob.ClaimBatch(context.Background(), "w-1", 10, 30*time.Second, now)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 claimed records, got %d", len(recs))
	}
	if recs[0].Status != core.StatusProcessing || recs[0].Attempts != 1 || recs[0].LockedBy != "w-1" || recs[0].LockedUntil == nil {
		t.Fatalf("expected updated lease fields on claimed record, got %+v", recs[0])
	}

	var sawBatchUpdate bool
	for _, q := range state.queries {
		if strings.Contains(q.query, "WHERE id IN (?, ?)") {
			sawBatchUpdate = true
		}
	}
	if !sawBatchUpdate {
		t.Fatal("expected two-step UPDATE ... WHERE id IN (?, ?) in ClaimBatch")
	}

	if err := ob.MarkPublished(context.Background(), "msg-1", "w-1", now); err != nil {
		t.Fatalf("MarkPublished: %v", err)
	}
	if err := ob.MarkFailed(context.Background(), "msg-1", "w-1", "err", now.Add(time.Minute), false); err != nil {
		t.Fatalf("MarkFailed retry: %v", err)
	}
	if err := ob.MarkFailed(context.Background(), "msg-1", "w-1", "fatal", now, true); err != nil {
		t.Fatalf("MarkFailed dead: %v", err)
	}
	if _, err := ob.Prune(context.Background(), now, 500); err != nil {
		t.Fatalf("Prune: %v", err)
	}
}

func TestInboxRecordIfAbsentAndPrune(t *testing.T) {
	calls := 0
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "INSERT IGNORE INTO") {
				calls++
				if calls == 1 {
					return driver.RowsAffected(1), nil
				}
				return driver.RowsAffected(0), nil
			}
			return driver.RowsAffected(2), nil
		},
	}

	db := newMockSQLDB(t, state)
	store, _ := New(db)
	in := store.Inbox()
	now := time.Now().UTC()

	inserted, err := in.RecordIfAbsent(context.Background(), "billing", "m-1", "order.paid", now, now.Add(time.Hour))
	if err != nil || !inserted {
		t.Fatalf("first RecordIfAbsent expected inserted=true, got %v err=%v", inserted, err)
	}
	inserted, err = in.RecordIfAbsent(context.Background(), "billing", "m-1", "order.paid", now, now.Add(time.Hour))
	if err != nil || inserted {
		t.Fatalf("second RecordIfAbsent expected inserted=false, got %v err=%v", inserted, err)
	}
	deleted, err := in.Prune(context.Background(), now, 100)
	if err != nil || deleted != 2 {
		t.Fatalf("Prune expected 2, got %d err=%v", deleted, err)
	}
}

func TestIdempotencyAcquireLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		insertRows   int64
		existingRow  []driver.Value
		wantAcquired bool
		wantErr      error
	}{
		{
			name:         "fresh insert acquires",
			insertRows:   1,
			wantAcquired: true,
		},
		{
			name:       "completed same hash replays",
			insertRows: 0,
			existingRow: []driver.Value{
				"hash-ok", "completed", int64(201), []byte(`{"Content-Type":["application/json"]}`), []byte(`{"ok":true}`),
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      nil,
		},
		{
			name:       "payload mismatch returns error",
			insertRows: 0,
			existingRow: []driver.Value{
				"hash-other", "completed", int64(201), []byte(`{}`), []byte(`{}`),
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      core.ErrIdempotencyPayloadMismatch,
		},
		{
			name:       "active in_progress returns conflict",
			insertRows: 0,
			existingRow: []driver.Value{
				"hash-ok", "in_progress", int64(0), []byte(`{}`), nil,
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      core.ErrIdempotencyConflict,
		},
		{
			name:       "expired lease reclaims",
			insertRows: 0,
			existingRow: []driver.Value{
				"hash-ok", "in_progress", int64(0), []byte(`{}`), nil,
				now.Add(-time.Second), now.Add(time.Hour),
			},
			wantAcquired: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &mockDBState{
				execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
					if strings.Contains(query, "INSERT IGNORE INTO") {
						return driver.RowsAffected(tc.insertRows), nil
					}
					return driver.RowsAffected(1), nil
				},
				queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
					return &mockRows{
						cols: []string{"request_hash", "status", "response_status", "response_headers", "response_body", "locked_until", "expires_at"},
						data: [][]driver.Value{tc.existingRow},
					}, nil
				},
			}
			db := newMockSQLDB(t, state)
			store, _ := New(db)
			idemp := store.Idempotency()

			res, err := idemp.Acquire(context.Background(), "POST /orders", "k-1", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected err=%v, got %v", tc.wantErr, err)
			}
			if res.Acquired != tc.wantAcquired {
				t.Fatalf("expected acquired=%v, got %v", tc.wantAcquired, res.Acquired)
			}
			if err := idemp.Complete(context.Background(), "POST /orders", "k-1", http.StatusCreated, http.Header{"X-Test": {"1"}}, []byte(`{}`), now.Add(time.Hour)); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if err := idemp.Release(context.Background(), "POST /orders", "k-1"); err != nil {
				t.Fatalf("Release: %v", err)
			}
			if _, err := idemp.Prune(context.Background(), now, 100); err != nil {
				t.Fatalf("Prune: %v", err)
			}
		})
	}
}

func TestIdempotencyAcquireRetriesAndTxIsolation(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{"request_hash", "status", "response_status", "response_headers", "response_body", "locked_until", "expires_at"}

	t.Run("insert runs outside tx and select runs inside tx", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT IGNORE INTO") {
					if inTx {
						t.Fatal("expected INSERT IGNORE to run outside transaction")
					}
					return driver.RowsAffected(0), nil
				}
				if !inTx {
					t.Fatal("expected reclaim UPDATE to run inside transaction")
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected SELECT ... FOR UPDATE to run inside transaction")
				}
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"hash-ok", "in_progress", int64(0), []byte(`{}`), nil,
						now.Add(-time.Second), now.Add(time.Hour),
					}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		res, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-1", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		if !res.Acquired {
			t.Fatal("expected Acquired=true on expired lease reclaim")
		}
	})

	t.Run("retries on sql.ErrNoRows after concurrent release", func(t *testing.T) {
		var insertCalls int
		var selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT IGNORE INTO") {
					if inTx {
						t.Fatal("expected INSERT IGNORE outside tx")
					}
					insertCalls++
					if insertCalls == 1 {
						return driver.RowsAffected(0), nil
					}
					return driver.RowsAffected(1), nil
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected SELECT ... FOR UPDATE inside tx")
				}
				selectCalls++
				return &mockRows{cols: cols}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		res, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-race", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		if !res.Acquired {
			t.Fatal("expected Acquired=true after retry")
		}
		if insertCalls != 2 || selectCalls != 1 {
			t.Fatalf("expected 2 inserts and 1 select, got inserts=%d selects=%d", insertCalls, selectCalls)
		}
	})

	t.Run("retries on MySQL deadlock 1213 in select and succeeds", func(t *testing.T) {
		var insertCalls int
		var selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT IGNORE INTO") {
					insertCalls++
				}
				return driver.RowsAffected(0), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				selectCalls++
				if selectCalls <= 2 {
					return nil, errors.New("Error 1213 (40001): Deadlock found when trying to get lock; try restarting transaction")
				}
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"hash-ok", "completed", int64(201), []byte(`{}`), []byte(`{"id":"1"}`),
						now.Add(time.Minute), now.Add(time.Hour),
					}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		res, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-deadlock", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		if res.Acquired || res.Entry.ResponseStatus != http.StatusCreated {
			t.Fatalf("expected replayed 201 entry, got %+v", res)
		}
		if insertCalls != 3 || selectCalls != 3 {
			t.Fatalf("expected 3 attempts, got inserts=%d selects=%d", insertCalls, selectCalls)
		}
	})

	t.Run("retries on MySQL deadlock in insert and reclaim update", func(t *testing.T) {
		var insertCalls int
		var updateCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT IGNORE INTO") {
					insertCalls++
					if insertCalls == 1 {
						return nil, errors.New("Error 1213: Deadlock found when trying to get lock")
					}
					return driver.RowsAffected(0), nil
				}
				updateCalls++
				if updateCalls == 1 {
					return nil, errors.New("Deadlock found when trying to get lock; try restarting transaction")
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"hash-ok", "in_progress", int64(0), []byte(`{}`), nil,
						now.Add(-time.Second), now.Add(time.Hour),
					}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		res, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-update-dl", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		if !res.Acquired {
			t.Fatal("expected Acquired=true after insert and update deadlock retries")
		}
		if insertCalls != 3 || updateCalls != 2 {
			t.Fatalf("expected 3 inserts and 2 updates, got inserts=%d updates=%d", insertCalls, updateCalls)
		}
	})

	t.Run("stops after maxAcquireAttempts on persistent deadlock", func(t *testing.T) {
		var selectCalls int
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(0), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				selectCalls++
				return nil, errors.New("Error 1213: Deadlock found")
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		_, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-fail", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err == nil || !strings.Contains(err.Error(), "1213") {
			t.Fatalf("expected deadlock error after exhausting retries, got %v", err)
		}
		if selectCalls != maxAcquireAttempts {
			t.Fatalf("expected %d attempts, got %d", maxAcquireAttempts, selectCalls)
		}
	})

	t.Run("stops on context cancellation during deadlock backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var selectCalls int
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(0), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				selectCalls++
				cancel()
				return nil, errors.New("Error 1213: Deadlock found")
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		_, err := store.Idempotency().Acquire(ctx, "POST /orders", "k-cancel", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if selectCalls != 1 {
			t.Fatalf("expected 1 attempt before cancel, got %d", selectCalls)
		}
	})
}
