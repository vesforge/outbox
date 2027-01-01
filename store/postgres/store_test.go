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
	mu       sync.Mutex
	queries  []recordedQuery
	commits  int
	rollback int
	execFn   func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error)
	queryFn  func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error)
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

func (t *mockTx) Commit() error {
	t.conn.state.mu.Lock()
	t.conn.state.commits++
	t.conn.state.mu.Unlock()
	t.conn.inTx = false
	return nil
}
func (t *mockTx) Rollback() error {
	t.conn.state.mu.Lock()
	t.conn.state.rollback++
	t.conn.state.mu.Unlock()
	t.conn.inTx = false
	return nil
}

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
	if _, err := New(db, WithSchema(strings.Repeat("s", 64))); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >63-byte schema, got %v", err)
	}
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for prefix, got %v", err)
	}
	if _, err := New(db, WithTablePrefix(strings.Repeat("p", 21))); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >20-byte prefix, got %v", err)
	}

	store, err := New(db, WithSchema("logistics"), WithTablePrefix("shp"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("outbox_messages"); got != `"logistics"."shp_outbox_messages"` {
		t.Fatalf("unexpected quoted tableName: %s", got)
	}
}

func TestMigrateRewritesAndSplitsStatements(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)
	store, err := New(db, WithSchema("logistics"), WithTablePrefix("shp_"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// lock + schema + ledger table + 0001 (check + 3 tables + 5 indexes + record)
	// + 0002 (check + drop + create index + record) + 0003 (check + create index + record) = 20 statements.
	if len(state.queries) != 20 {
		t.Fatalf("expected 20 statements, got %d", len(state.queries))
	}
	if state.commits != 1 {
		t.Fatalf("expected 1 migration commit, got %d", state.commits)
	}
	for i, q := range state.queries {
		if !q.inTx {
			t.Fatalf("expected migration query %d inside transaction: %s", i, q.query)
		}
	}
	if !strings.Contains(state.queries[0].query, "pg_advisory_xact_lock($1)") {
		t.Fatalf("expected advisory xact lock first, got: %s", state.queries[0].query)
	}
	if !strings.Contains(state.queries[1].query, `CREATE SCHEMA IF NOT EXISTS "logistics"`) {
		t.Fatalf("unexpected schema query: %s", state.queries[1].query)
	}
	joined := ""
	for _, q := range state.queries[2:] {
		joined += q.query + "\n"
	}
	if !strings.Contains(joined, `"logistics"."shp_outbox_schema_migrations"`) ||
		!strings.Contains(joined, `"logistics"."shp_outbox_messages"`) ||
		!strings.Contains(joined, `"shp_idx_outbox_messages_poll"`) ||
		!strings.Contains(joined, `"shp_idx_outbox_messages_lease"`) ||
		!strings.Contains(joined, `"shp_idx_outbox_messages_dead_created_at"`) ||
		!strings.Contains(joined, "lock_token") {
		t.Fatalf("expected quoted rewritten table/index names and outbox_schema_migrations, got:\n%s", joined)
	}
	if !strings.Contains(joined, `DROP INDEX IF EXISTS "logistics"."shp_idx_outbox_messages_poll"`) ||
		!strings.Contains(joined, "WHERE status = 'pending'") ||
		!strings.Contains(joined, "WHERE status = 'dead'") {
		t.Fatalf("expected qualified DROP INDEX, narrowed poll index, and dead index, got:\n%s", joined)
	}
	if strings.Contains(strings.ReplaceAll(joined, `DROP INDEX IF EXISTS "logistics"."shp_idx_`, ""), `"logistics"."shp_idx_`) {
		t.Fatalf("index name must not include schema prefix in postgres:\n%s", joined)
	}
}

func TestSplitSQLStatementsEdgeCases(t *testing.T) {
	sqlText := `
-- comment with ; semicolon
/* block /* nested ; */ comment */
CREATE TABLE t (a TEXT DEFAULT 'semi;colon''s', "col;name" INT);
SELECT $tag$body; with ; semicolons$tag$;
-- trailing comment only;
`
	stmts := splitSQLStatements(sqlText)
	if len(stmts) != 2 {
		t.Fatalf("expected 2 statements, got %d: %#v", len(stmts), stmts)
	}
	if !strings.Contains(stmts[0], "'semi;colon''s'") || !strings.Contains(stmts[0], `"col;name"`) {
		t.Fatalf("literal or identifier corrupted: %s", stmts[0])
	}
	if !strings.Contains(stmts[1], "$tag$body; with ; semicolons$tag$") {
		t.Fatalf("dollar-quoted string corrupted: %s", stmts[1])
	}
}

func TestOutboxInsertClaimSplitSortAndGuards(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	leaseEnd := now.Add(30 * time.Second)
	later := now.Add(10 * time.Second)
	cols := []string{
		"id", "topic", "aggregate_key", "payload", "headers",
		"status", "attempts", "max_attempts", "available_at",
		"locked_until", "locked_by", "last_error", "created_at", "published_at",
	}
	var claimCalls int
	state := &mockDBState{
		queryFn: func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error) {
			claimCalls++
			if !inTx {
				t.Fatalf("expected claim query %d to execute inside transaction: %s", claimCalls, query)
			}
			if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
				t.Fatalf("expected FOR UPDATE SKIP LOCKED in claim query: %s", query)
			}
			if claimCalls == 1 {
				if !strings.Contains(query, "status = 'pending' AND available_at <= $1") {
					t.Fatalf("first claim query must target pending rows: %s", query)
				}
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"msg-2", "shipment.created", "shp-2", []byte(`{}`), []byte(`{"traceparent":"00-1"}`),
						"processing", int64(1), int64(5), later,
						leaseEnd, "w-1", "", now, nil,
					}},
				}, nil
			}
			if !strings.Contains(query, "status = 'processing' AND locked_until <= $1") {
				t.Fatalf("second claim query must reclaim expired leases: %s", query)
			}
			if strings.Contains(query, "NOT IN") {
				t.Fatalf("second claim query must omit NOT IN when leaseDuration > 0: %s", query)
			}
			if args[1].Value != int64(9) {
				t.Fatalf("expected remaining limit 9, got %v", args[1].Value)
			}
			return &mockRows{
				cols: cols,
				data: [][]driver.Value{{
					"msg-1", "shipment.created", "shp-1", []byte(`{}`), []byte(`{}`),
					"processing", int64(2), int64(5), now,
					leaseEnd, "w-1", "", now, nil,
				}},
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
	// Nil payload normalized to empty non-nil []byte{}.
	if err := ob.Insert(core.WithTx(context.Background(), tx), core.Record{
		ID:          "msg-1",
		Topic:       "shipment.created",
		Payload:     nil,
		Status:      core.StatusPending,
		MaxAttempts: 5,
		AvailableAt: now,
		CreatedAt:   now,
	}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if !state.queries[0].inTx {
		t.Fatal("expected Outbox.Insert to execute inside active tx from context")
	}
	if b, ok := state.queries[0].args[3].Value.([]byte); !ok || b == nil {
		t.Fatalf("expected non-nil empty payload arg, got %#v", state.queries[0].args[3].Value)
	}

	recs, err := ob.ClaimBatch(context.Background(), "w-1", 10, 30*time.Second, now)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(recs) != 2 || recs[0].ID != "msg-1" || recs[1].ID != "msg-2" {
		t.Fatalf("expected claimed records sorted by (AvailableAt, ID), got %+v", recs)
	}
	if recs[1].Headers["traceparent"] != "00-1" {
		t.Fatalf("expected header preserved, got %+v", recs[1].Headers)
	}

	// Empty workerID rejected.
	if err := ob.MarkPublished(context.Background(), "msg-1", "", now); !errors.Is(err, core.ErrEmptyWorkerID) {
		t.Fatalf("expected ErrEmptyWorkerID, got %v", err)
	}
	if err := ob.MarkFailed(context.Background(), "msg-1", "", "err", now, false); !errors.Is(err, core.ErrEmptyWorkerID) {
		t.Fatalf("expected ErrEmptyWorkerID, got %v", err)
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
	// Verify all Mark* queries guard on status = 'processing'.
	for _, q := range state.queries[len(state.queries)-3:] {
		if !strings.Contains(q.query, "status = 'processing' AND locked_by =") {
			t.Fatalf("expected status='processing' guard in query: %s", q.query)
		}
	}

	if _, err := ob.PruneOutbox(context.Background(), now, 0); err != nil {
		t.Fatalf("PruneOutbox: %v", err)
	}
	last := state.queries[len(state.queries)-1]
	if last.args[1].Value != int64(core.DefaultPruneLimit) {
		t.Fatalf("expected DefaultPruneLimit %d, got %v", core.DefaultPruneLimit, last.args[1].Value)
	}
}

func TestOutboxClaimBatchRollsBackOnLeaseQueryErrorAndZeroLease(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{
		"id", "topic", "aggregate_key", "payload", "headers",
		"status", "attempts", "max_attempts", "available_at",
		"locked_until", "locked_by", "last_error", "created_at", "published_at",
	}

	t.Run("rolls back tx when lease query fails", func(t *testing.T) {
		var calls int
		state := &mockDBState{
			queryFn: func(_ string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected query inside transaction")
				}
				calls++
				if calls == 1 {
					return &mockRows{
						cols: cols,
						data: [][]driver.Value{{
							"msg-1", "t", "k", []byte(`{}`), []byte(`{}`),
							"processing", int64(1), int64(5), now,
							now, "w-1", "", now, nil,
						}},
					}, nil
				}
				return nil, errors.New("lease query failed")
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)
		if _, err := store.Outbox().ClaimBatch(context.Background(), "w-1", 5, 0, now); err == nil {
			t.Fatal("expected lease query error")
		}
		if state.commits != 0 || state.rollback != 1 {
			t.Fatalf("expected tx rollback without commit, got commits=%d rollback=%d", state.commits, state.rollback)
		}
	})

	t.Run("zero lease duration excludes already claimed pending ids", func(t *testing.T) {
		var calls int
		var sawExclude bool
		state := &mockDBState{
			queryFn: func(query string, args []driver.NamedValue, _ bool) (driver.Rows, error) {
				calls++
				if calls == 1 {
					return &mockRows{
						cols: cols,
						data: [][]driver.Value{
							{
								"p-1", "t", "k", []byte(`{}`), []byte(`{}`),
								"processing", int64(1), int64(5), now,
								now, "w-1", "", now, nil,
							},
							{
								"p-2", "t", "k", []byte(`{}`), []byte(`{}`),
								"processing", int64(1), int64(5), now,
								now, "w-1", "", now, nil,
							},
						},
					}, nil
				}
				if strings.Contains(query, "AND id NOT IN (SELECT jsonb_array_elements_text($5::jsonb))") &&
					args[4].Value == `["p-1","p-2"]` {
					sawExclude = true
				}
				return &mockRows{cols: cols}, nil
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)
		recs, err := store.Outbox().ClaimBatch(context.Background(), "w-1", 5, 0, now)
		if err != nil || len(recs) != 2 {
			t.Fatalf("expected 2 claimed records, got len=%d err=%v", len(recs), err)
		}
		if !sawExclude {
			t.Fatal("expected lease query to exclude p-1 and p-2")
		}
		if state.commits != 1 {
			t.Fatalf("expected 1 commit, got %d", state.commits)
		}
	})
}

func TestInboxRecordIfAbsentReclaimAndPrune(t *testing.T) {
	calls := 0
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "ON CONFLICT (consumer_group, message_id) DO UPDATE") {
				if !strings.Contains(query, "expires_at <= EXCLUDED.processed_at") {
					t.Fatalf("expected expired inbox reclaim predicate, got: %s", query)
				}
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
	deleted, err := in.PruneInbox(context.Background(), now, 100)
	if err != nil || deleted != 3 {
		t.Fatalf("PruneInbox expected 3, got %d err=%v", deleted, err)
	}
}

func TestIdempotencyAcquireLifecycleAndFencing(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		insertRows   int64
		existingRow  []driver.Value
		wantAcquired bool
		wantErr      error
	}{
		{
			name:         "fresh insert acquires with lock token",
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
			name:       "stale lock with mismatched hash returns mismatch without reclaim",
			insertRows: 0,
			existingRow: []driver.Value{
				"hash-other", "in_progress", int64(0), []byte(`{}`), nil,
				now.Add(-time.Second), now.Add(time.Hour),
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
			name:       "expired lease matching hash reclaims with new token",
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
			if res.Acquired && res.Entry.LockToken == "" {
				t.Fatal("expected non-empty LockToken when acquired")
			}

			token := res.Entry.LockToken
			if token == "" {
				token = "tok-test"
			}
			if err := idemp.Complete(context.Background(), "POST /orders", "k-1", token, http.StatusCreated, http.Header{"X-Test": {"1"}}, []byte(`{}`), now.Add(time.Hour)); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if err := idemp.Release(context.Background(), "POST /orders", "k-1", token); err != nil {
				t.Fatalf("Release: %v", err)
			}
			if _, err := idemp.PruneIdempotency(context.Background(), now, 100); err != nil {
				t.Fatalf("PruneIdempotency: %v", err)
			}

			var sawCompleteFence, sawReleaseFence bool
			for _, q := range state.queries {
				if strings.Contains(q.query, "SET status = 'completed'") && strings.Contains(q.query, "status = 'in_progress' AND lock_token = $7") {
					sawCompleteFence = true
				}
				if strings.Contains(q.query, "DELETE FROM") && strings.Contains(q.query, "status = 'in_progress' AND lock_token = $3") {
					sawReleaseFence = true
				}
			}
			if !sawCompleteFence || !sawReleaseFence {
				t.Fatalf("expected fenced Complete (%v) and Release (%v) queries", sawCompleteFence, sawReleaseFence)
			}
		})
	}
}

func TestIdempotencyAcquireRetriesOnNoRows(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{"request_hash", "status", "response_status", "response_headers", "response_body", "locked_until", "expires_at"}
	var insertCalls, selectCalls int
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "ON CONFLICT") {
				insertCalls++
				if insertCalls == 1 {
					return driver.RowsAffected(0), nil
				}
				return driver.RowsAffected(1), nil
			}
			return driver.RowsAffected(1), nil
		},
		queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			selectCalls++
			return &mockRows{cols: cols}, nil
		},
	}

	db := newMockSQLDB(t, state)
	store, _ := New(db)
	res, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-race", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
	if err != nil || !res.Acquired || insertCalls != 2 || selectCalls != 1 {
		t.Fatalf("expected retry success (inserts=2 selects=1), got acquired=%v inserts=%d selects=%d err=%v", res.Acquired, insertCalls, selectCalls, err)
	}
}

type fakeSQLStateErr struct {
	state string
	msg   string
}

func (e fakeSQLStateErr) Error() string    { return e.msg }
func (e fakeSQLStateErr) SQLState() string { return e.state }

type fakeLibPQErr struct {
	Code string
	msg  string
}

func (e *fakeLibPQErr) Error() string { return e.msg }

func TestIsUniqueViolationStructuredPrecedence(t *testing.T) {
	// Wrapped non-23505 SQLState must NOT match outer "duplicate key" substring.
	wrappedNonDup := errors.Join(fakeSQLStateErr{state: "22P02", msg: "duplicate key value violates unique constraint"})
	if isUniqueViolation(wrappedNonDup) {
		t.Fatal("expected non-23505 SQLState not to match substring fallback")
	}
	// lib/pq-style Code:"23505" matches even with non-English message text.
	if !isUniqueViolation(&fakeLibPQErr{Code: "23505", msg: "clave duplicada"}) {
		t.Fatal("expected lib/pq Code 23505 to match")
	}
	// Typed-nil pointer must not panic.
	var nilPQ *fakeLibPQErr
	if isUniqueViolation(nilPQ) {
		t.Fatal("expected typed-nil error to return false")
	}
}
