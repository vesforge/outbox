package postgres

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

func TestNewValidationAndTableNames(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("expected ErrNilDB, got %v", err)
	}

	db := newMockSQLDB(t, &mockDBState{})
	if _, err := New(db, WithSchema("bad;schema")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for schema, got %v", err)
	}
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for prefix, got %v", err)
	}

	store, err := New(db, WithSchema("logistics"), WithTablePrefix("shp"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("outbox_messages"); got != "logistics.shp_outbox_messages" {
		t.Fatalf("unexpected tableName: %s", got)
	}
}

func TestMigrateRewritesSchemaAndPrefix(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)
	store, err := New(db, WithSchema("logistics"), WithTablePrefix("shp_"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(state.queries) < 2 {
		t.Fatalf("expected schema + migration queries, got %d", len(state.queries))
	}
	if !strings.Contains(state.queries[0].query, "CREATE SCHEMA IF NOT EXISTS logistics") {
		t.Fatalf("unexpected schema query: %s", state.queries[0].query)
	}
	mig := state.queries[1].query
	if !strings.Contains(mig, "logistics.shp_outbox_messages") || !strings.Contains(mig, "shp_idx_outbox_messages_poll") {
		t.Fatalf("expected rewritten table/index names, got:\n%s", mig)
	}
	if strings.Contains(mig, "logistics.shp_idx_") {
		t.Fatalf("index name must not include schema prefix in postgres:\n%s", mig)
	}
}

func TestOutboxInsertUsesTxContextAndClaimBatch(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	leaseEnd := now.Add(30 * time.Second)
	state := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
				t.Fatalf("expected FOR UPDATE SKIP LOCKED in claim query: %s", query)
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
						"processing", int64(1), int64(5), now,
						leaseEnd, "w-1", "", now, nil,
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

	txCtx := core.WithTx(context.Background(), tx)
	ob := store.Outbox()
	err = ob.Insert(txCtx, core.Record{
		ID:          "msg-1",
		Topic:       "shipment.created",
		Payload:     []byte(`{"id":"1"}`),
		Status:      core.StatusPending,
		MaxAttempts: 5,
		AvailableAt: now,
		CreatedAt:   now,
	})
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if !state.queries[0].inTx {
		t.Fatal("expected Outbox.Insert to execute inside active tx from context")
	}

	recs, err := ob.ClaimBatch(context.Background(), "w-1", 10, 30*time.Second, now)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(recs) != 1 || recs[0].Headers["traceparent"] != "00-1" {
		t.Fatalf("unexpected claimed records: %+v", recs)
	}

	if err := ob.MarkPublished(context.Background(), "msg-1", "w-1", now); err != nil {
		t.Fatalf("MarkPublished: %v", err)
	}
	if err := ob.MarkFailed(context.Background(), "msg-1", "w-1", "timeout", now.Add(time.Minute), false); err != nil {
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
			if strings.Contains(query, "ON CONFLICT (consumer_group, message_id) DO NOTHING") {
				calls++
				if calls == 1 {
					return driver.RowsAffected(1), nil
				}
				return driver.RowsAffected(0), nil
			}
			return driver.RowsAffected(3), nil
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
	if err != nil || deleted != 3 {
		t.Fatalf("Prune expected 3, got %d err=%v", deleted, err)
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
					if strings.Contains(query, "ON CONFLICT") {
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
