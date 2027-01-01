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
	txOpts  []driver.TxOptions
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
func (c *mockConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.txOpts = append(c.state.txOpts, opts)
	c.state.mu.Unlock()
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

type mockMySQLError string

func (e mockMySQLError) Error() string { return string(e) }

const errDupKey = mockMySQLError("Error 1062 (23000): Duplicate entry 'k' for key 'PRIMARY'")

func TestNewValidationAndTablePrefix(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("expected ErrNilDB, got %v", err)
	}

	db := newMockSQLDB(t, &mockDBState{})
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier, got %v", err)
	}
	if _, err := New(db, WithTablePrefix(strings.Repeat("p", 21))); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >20-byte prefix, got %v", err)
	}

	store, err := New(db, WithTablePrefix("logi"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("outbox_messages"); got != "`logi_outbox_messages`" {
		t.Fatalf("unexpected quoted tableName: %s", got)
	}
}

func TestMigrateSplitsStatementsAndAppliesQuotedPrefix(t *testing.T) {
	var sawLock, sawUnlock bool
	state := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if strings.Contains(query, "GET_LOCK") {
				sawLock = true
				return &mockRows{cols: []string{"l"}, data: [][]driver.Value{{int64(1)}}}, nil
			}
			if strings.Contains(query, "RELEASE_LOCK") {
				sawUnlock = true
				return &mockRows{cols: []string{"r"}, data: [][]driver.Value{{int64(1)}}}, nil
			}
			return &mockRows{}, nil
		},
	}
	db := newMockSQLDB(t, state)
	store, err := New(db, WithTablePrefix("logi_"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if !sawLock || !sawUnlock {
		t.Fatalf("expected GET_LOCK (%v) and RELEASE_LOCK (%v)", sawLock, sawUnlock)
	}
	// GET_LOCK + 3 CREATE TABLE + 1 CREATE INDEX + RELEASE_LOCK = 6 queries.
	if len(state.queries) != 6 {
		t.Fatalf("expected 6 queries (lock + 4 DDL + unlock), got %d", len(state.queries))
	}
	if !strings.Contains(state.queries[1].query, "`logi_outbox_messages`") ||
		!strings.Contains(state.queries[1].query, "`logi_idx_outbox_messages_lease`") {
		t.Fatalf("expected quoted prefixed outbox table and lease index, got: %s", state.queries[1].query)
	}
	if !strings.Contains(state.queries[2].query, "`logi_inbox_messages`") {
		t.Fatalf("expected quoted prefixed inbox table, got: %s", state.queries[2].query)
	}
	if !strings.Contains(state.queries[3].query, "`logi_idempotency_keys`") ||
		!strings.Contains(state.queries[3].query, "lock_token") {
		t.Fatalf("expected quoted prefixed idempotency table with lock_token, got: %s", state.queries[3].query)
	}
	if !strings.Contains(state.queries[4].query, "`logi_idx_outbox_messages_dead_created_at`") ||
		!strings.Contains(state.queries[4].query, "ON `logi_outbox_messages`") {
		t.Fatalf("expected quoted prefixed dead-letter index on table, got: %s", state.queries[4].query)
	}
}

func TestMigrateLockFailureAndDuplicateIndexTolerance(t *testing.T) {
	// GET_LOCK returning 0 must fail Migrate without running DDL.
	failState := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if strings.Contains(query, "GET_LOCK") {
				return &mockRows{cols: []string{"l"}, data: [][]driver.Value{{int64(0)}}}, nil
			}
			return &mockRows{}, nil
		},
	}
	failStore, _ := New(newMockSQLDB(t, failState))
	if err := failStore.Migrate(context.Background()); err == nil || !strings.Contains(err.Error(), "not acquired") {
		t.Fatalf("expected lock acquisition error, got %v", err)
	}

	// Duplicate index name (Error 1061) on CREATE INDEX is tolerated even with leading comments.
	dupIdxState := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if strings.Contains(query, "GET_LOCK") || strings.Contains(query, "RELEASE_LOCK") {
				return &mockRows{cols: []string{"l"}, data: [][]driver.Value{{int64(1)}}}, nil
			}
			return &mockRows{}, nil
		},
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "CREATE INDEX") {
				return nil, mockCodeNumberErr{Number: 1061, msg: "Error 1061: Duplicate key name"}
			}
			return driver.RowsAffected(0), nil
		},
	}
	dupStore, _ := New(newMockSQLDB(t, dupIdxState))
	if err := dupStore.Migrate(context.Background()); err != nil {
		t.Fatalf("expected Error 1061 on CREATE INDEX tolerated, got %v", err)
	}

	// Comment-prefixed CREATE INDEX still matches isDuplicateIndexNameError; typed-nil error never panics.
	if !isDuplicateIndexNameError("-- comment\n/* block */ CREATE INDEX idx ON t (c)", mockCodeNumberErr{Number: 1061}) {
		t.Fatal("expected comment-prefixed CREATE INDEX with Error 1061 to match")
	}
	var nilErr *mockCodeNumberErr
	if isDuplicateKeyError(nilErr) || isDeadlockError(nilErr) || isDuplicateIndexNameError("CREATE INDEX i ON t (c)", nilErr) {
		t.Fatal("expected typed-nil errors to return false without panicking")
	}
}

func TestSplitSQLStatementsEdgeCases(t *testing.T) {
	sqlText := `
-- line comment ;
# hash comment ;
/* block comment ; */
CREATE TABLE ` + "`t;1`" + ` (a VARCHAR(32) DEFAULT 'a\;b;c''d');
SELECT "x;y";
# trailing comment only
`
	stmts := splitSQLStatements(sqlText)
	if len(stmts) != 2 {
		t.Fatalf("expected 2 statements, got %d: %#v", len(stmts), stmts)
	}
}

func TestOutboxInsertClaimSplitAndGuards(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{
		"id", "topic", "aggregate_key", "payload", "headers",
		"status", "attempts", "max_attempts", "available_at",
		"locked_until", "locked_by", "last_error", "created_at", "published_at",
	}
	var claimCalls int
	state := &mockDBState{
		queryFn: func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error) {
			if strings.Contains(query, "SELECT id\n") || strings.Contains(query, "status = 'published' AND published_at < ?") {
				if !inTx {
					t.Fatal("expected PruneOutbox SELECT to run inside transaction")
				}
				return &mockRows{cols: []string{"id"}}, nil
			}
			claimCalls++
			if !inTx {
				t.Fatal("expected ClaimBatch SELECT to run inside transaction")
			}
			if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
				t.Fatalf("expected FOR UPDATE SKIP LOCKED, got: %s", query)
			}
			if claimCalls == 1 {
				if !strings.Contains(query, "status = 'pending' AND available_at <= ?") {
					t.Fatalf("first claim query must target pending rows: %s", query)
				}
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"msg-2", "shipment.dispatched", "shp-1", []byte(`{}`), []byte(`{}`),
						"pending", int64(0), int64(5), now.Add(time.Second),
						nil, "", "", now, nil,
					}},
				}, nil
			}
			if !strings.Contains(query, "status = 'processing' AND locked_until <= ?") {
				t.Fatalf("second claim query must reclaim expired leases: %s", query)
			}
			if args[1].Value != int64(9) {
				t.Fatalf("expected remaining limit 9, got %v", args[1].Value)
			}
			return &mockRows{
				cols: cols,
				data: [][]driver.Value{{
					"msg-1", "shipment.created", "shp-1", []byte(`{"id":"1"}`), []byte(`{"traceparent":"00-1"}`),
					"processing", int64(1), int64(5), now,
					now.Add(-time.Second), "dead-w", "", now, nil,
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
		t.Fatal("expected Insert to run in context tx")
	}
	if b, ok := state.queries[0].args[3].Value.([]byte); !ok || b == nil {
		t.Fatalf("expected non-nil empty payload arg, got %#v", state.queries[0].args[3].Value)
	}

	recs, err := ob.ClaimBatch(context.Background(), "w-1", 10, 30*time.Second, now)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(state.txOpts) < 2 || state.txOpts[1].Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		t.Fatalf("expected ClaimBatch to open READ COMMITTED tx, got txOpts=%+v", state.txOpts)
	}
	if len(recs) != 2 || recs[0].ID != "msg-1" || recs[1].ID != "msg-2" {
		t.Fatalf("expected 2 claimed records sorted by (AvailableAt, ID), got %+v", recs)
	}
	if recs[0].Status != core.StatusProcessing || recs[0].Attempts != 2 || recs[0].LockedBy != "w-1" || recs[0].LockedUntil == nil {
		t.Fatalf("expected updated lease fields on reclaimed record, got %+v", recs[0])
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

	if err := ob.MarkPublished(context.Background(), "msg-1", "", now); !errors.Is(err, core.ErrEmptyWorkerID) {
		t.Fatalf("expected ErrEmptyWorkerID, got %v", err)
	}
	if err := ob.MarkFailed(context.Background(), "msg-1", "", "e", now, false); !errors.Is(err, core.ErrEmptyWorkerID) {
		t.Fatalf("expected ErrEmptyWorkerID, got %v", err)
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
	for _, q := range state.queries[len(state.queries)-3:] {
		if !strings.Contains(q.query, "status = 'processing' AND locked_by = ?") {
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

type mockResult struct {
	lastID   int64
	affected int64
}

func (r mockResult) LastInsertId() (int64, error) { return r.lastID, nil }
func (r mockResult) RowsAffected() (int64, error) { return r.affected, nil }

func TestInboxRecordIfAbsentDuplicateKeyAndReclaim(t *testing.T) {
	now := time.Now().UTC()
	insertCalls := 0
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "INSERT IGNORE") {
				t.Fatalf("must not use INSERT IGNORE: %s", query)
			}
			switch {
			case strings.Contains(query, "ON DUPLICATE KEY UPDATE"):
				if !strings.Contains(query, "LAST_INSERT_ID(1)") || !strings.Contains(query, "LAST_INSERT_ID(2)") {
					t.Fatalf("expected LAST_INSERT_ID discriminator in query: %s", query)
				}
				insertCalls++
				switch insertCalls {
				case 1:
					return mockResult{lastID: 0, affected: 1}, nil // fresh insert
				case 2:
					return mockResult{lastID: 2, affected: 1}, nil // active duplicate (even under clientFoundRows=true)
				case 3:
					return mockResult{lastID: 1, affected: 2}, nil // reclaimed expired row
				default:
					return nil, errors.New("Error 1364: Field doesn't have a default value")
				}
			case strings.Contains(query, "DELETE FROM"):
				return driver.RowsAffected(2), nil
			default:
				return driver.RowsAffected(0), nil
			}
		},
		queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
			if strings.Contains(query, "SELECT consumer_group, message_id") {
				if !inTx || !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
					t.Fatalf("expected PruneInbox SELECT ... FOR UPDATE SKIP LOCKED in tx, got inTx=%v query=%s", inTx, query)
				}
				return &mockRows{
					cols: []string{"consumer_group", "message_id"},
					data: [][]driver.Value{{"billing", "m-1"}, {"billing", "m-2"}},
				}, nil
			}
			return &mockRows{cols: []string{"consumer_group", "message_id"}}, nil
		},
	}

	db := newMockSQLDB(t, state)
	store, _ := New(db)
	in := store.Inbox()

	inserted, err := in.RecordIfAbsent(context.Background(), "billing", "m-1", "order.paid", now, now.Add(time.Hour))
	if err != nil || !inserted {
		t.Fatalf("first RecordIfAbsent expected inserted=true, got %v err=%v", inserted, err)
	}
	inserted, err = in.RecordIfAbsent(context.Background(), "billing", "m-1", "order.paid", now, now.Add(time.Hour))
	if err != nil || inserted {
		t.Fatalf("second RecordIfAbsent expected inserted=false (duplicate unexpired), got %v err=%v", inserted, err)
	}
	inserted, err = in.RecordIfAbsent(context.Background(), "billing", "m-1", "order.paid", now, now.Add(time.Hour))
	if err != nil || !inserted {
		t.Fatalf("third RecordIfAbsent expected inserted=true (reclaimed expired), got %v err=%v", inserted, err)
	}
	if _, err := in.RecordIfAbsent(context.Background(), "billing", "m-2", "order.paid", now, now.Add(time.Hour)); err == nil {
		t.Fatal("expected non-duplicate INSERT error to propagate")
	}
	deleted, err := in.PruneInbox(context.Background(), now, 100)
	if err != nil || deleted != 2 {
		t.Fatalf("PruneInbox expected 2, got %d err=%v", deleted, err)
	}
}

func TestIdempotencyAcquireLifecycleAndFencing(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		insertErr    error
		existingRow  []driver.Value
		wantAcquired bool
		wantErr      error
	}{
		{
			name:         "fresh insert acquires with lock token",
			insertErr:    nil,
			wantAcquired: true,
		},
		{
			name:      "completed same hash replays",
			insertErr: errDupKey,
			existingRow: []driver.Value{
				"hash-ok", "completed", int64(201), []byte(`{"Content-Type":["application/json"]}`), []byte(`{"ok":true}`),
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      nil,
		},
		{
			name:      "payload mismatch returns error",
			insertErr: errDupKey,
			existingRow: []driver.Value{
				"hash-other", "completed", int64(201), []byte(`{}`), []byte(`{}`),
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      core.ErrIdempotencyPayloadMismatch,
		},
		{
			name:      "stale lock with mismatched hash returns mismatch without reclaim",
			insertErr: errDupKey,
			existingRow: []driver.Value{
				"hash-other", "in_progress", int64(0), []byte(`{}`), nil,
				now.Add(-time.Second), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      core.ErrIdempotencyPayloadMismatch,
		},
		{
			name:      "active in_progress returns conflict",
			insertErr: errDupKey,
			existingRow: []driver.Value{
				"hash-ok", "in_progress", int64(0), []byte(`{}`), nil,
				now.Add(time.Minute), now.Add(time.Hour),
			},
			wantAcquired: false,
			wantErr:      core.ErrIdempotencyConflict,
		},
		{
			name:      "expired lease matching hash reclaims with token",
			insertErr: errDupKey,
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
					if strings.Contains(query, "INSERT IGNORE") {
						t.Fatalf("must not use INSERT IGNORE: %s", query)
					}
					if strings.Contains(query, "INSERT INTO") {
						if tc.insertErr != nil {
							return nil, tc.insertErr
						}
						return driver.RowsAffected(1), nil
					}
					return driver.RowsAffected(1), nil
				},
				queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
					if strings.Contains(query, "SELECT scope, idempotency_key") {
						return &mockRows{cols: []string{"scope", "idempotency_key"}}, nil
					}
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
				if strings.Contains(q.query, "SET status = 'completed'") && strings.Contains(q.query, "status = 'in_progress' AND lock_token = ?") {
					sawCompleteFence = true
				}
				if strings.Contains(q.query, "DELETE FROM") && strings.Contains(q.query, "status = 'in_progress' AND lock_token = ?") {
					sawReleaseFence = true
				}
			}
			if !sawCompleteFence || !sawReleaseFence {
				t.Fatalf("expected fenced Complete (%v) and Release (%v) queries", sawCompleteFence, sawReleaseFence)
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
				if strings.Contains(query, "INSERT INTO") {
					if inTx {
						t.Fatal("expected INSERT to run outside transaction")
					}
					return nil, errDupKey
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
		if !res.Acquired || res.Entry.LockToken == "" {
			t.Fatal("expected Acquired=true with lock token on expired lease reclaim")
		}
	})

	t.Run("retries on sql.ErrNoRows after concurrent release", func(t *testing.T) {
		var insertCalls, selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT INTO") {
					if inTx {
						t.Fatal("expected INSERT outside tx")
					}
					insertCalls++
					if insertCalls == 1 {
						return nil, errDupKey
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
		if !res.Acquired || insertCalls != 2 || selectCalls != 1 {
			t.Fatalf("expected 2 inserts and 1 select, got acquired=%v inserts=%d selects=%d", res.Acquired, insertCalls, selectCalls)
		}
	})

	t.Run("retries on MySQL deadlock 1213 in select and succeeds", func(t *testing.T) {
		var insertCalls, selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT INTO") {
					insertCalls++
					return nil, errDupKey
				}
				return driver.RowsAffected(1), nil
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
		if res.Acquired || res.Entry.ResponseStatus != http.StatusCreated || insertCalls != 3 || selectCalls != 3 {
			t.Fatalf("expected replayed 201 after 3 attempts, got res=%+v inserts=%d selects=%d", res, insertCalls, selectCalls)
		}
	})

	t.Run("stops after maxAcquireAttempts on persistent deadlock", func(t *testing.T) {
		var selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT INTO") {
					return nil, errDupKey
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				selectCalls++
				return nil, errors.New("Error 1213: Deadlock found")
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		_, err := store.Idempotency().Acquire(context.Background(), "POST /orders", "k-fail", "hash-ok", now, now.Add(30*time.Second), now.Add(time.Hour))
		if err == nil || !strings.Contains(err.Error(), "1213") || selectCalls != maxAcquireAttempts {
			t.Fatalf("expected deadlock error after %d attempts, got calls=%d err=%v", maxAcquireAttempts, selectCalls, err)
		}
	})

	t.Run("stops on context cancellation during deadlock backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var selectCalls int
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT INTO") {
					return nil, errDupKey
				}
				return driver.RowsAffected(1), nil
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
		if !errors.Is(err, context.Canceled) || selectCalls != 1 {
			t.Fatalf("expected context.Canceled after 1 attempt, got calls=%d err=%v", selectCalls, err)
		}
	})
}

type mockZeroNumberErr struct{ Number int }

func (mockZeroNumberErr) Error() string { return "Error 1062: Duplicate entry" }

type mockCodeNumberErr struct {
	Number uint16
	msg    string
}

func (e mockCodeNumberErr) Error() string { return e.msg }

func TestHasMySQLErrorNumberAndChunkedPrune(t *testing.T) {
	// Zero-value Number: 0 must not shadow real errors or string fallback.
	if !isDuplicateKeyError(mockZeroNumberErr{Number: 0}) {
		t.Fatal("expected Number=0 not to suppress duplicate key fallback")
	}
	// errors.Join with a non-matching MySQL error followed by 1062/1213 must still match.
	joinedDup := errors.Join(mockCodeNumberErr{Number: 1406, msg: "data too long"}, mockCodeNumberErr{Number: 1062, msg: "dup"})
	if !isDuplicateKeyError(joinedDup) {
		t.Fatal("expected errors.Join containing 1062 to match duplicate key")
	}
	joinedDL := errors.Join(mockCodeNumberErr{Number: 1406, msg: "data too long"}, mockCodeNumberErr{Number: 1213, msg: "deadlock"})
	if !isDeadlockError(joinedDL) {
		t.Fatal("expected errors.Join containing 1213 to match deadlock")
	}

	// PruneInbox with > mysqlCompositeDeleteChunkSize keys must issue multiple DELETE chunks.
	total := mysqlCompositeDeleteChunkSize + 5
	data := make([][]driver.Value, total)
	for i := range total {
		data[i] = []driver.Value{"g", "m-" + time.Now().Format("150405") + "-" + string(rune('a'+(i%26))) + "-" + string(rune('a'+((i/26)%26)))}
	}
	var deleteCalls int
	state := &mockDBState{
		queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			return &mockRows{cols: []string{"consumer_group", "message_id"}, data: data}, nil
		},
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "DELETE FROM") {
				deleteCalls++
				return driver.RowsAffected(1), nil
			}
			return driver.RowsAffected(0), nil
		},
	}
	db := newMockSQLDB(t, state)
	store, _ := New(db)
	deleted, err := store.Inbox().PruneInbox(context.Background(), time.Now().UTC(), total)
	if err != nil {
		t.Fatalf("PruneInbox chunked: %v", err)
	}
	if deleteCalls != 2 || deleted != 2 {
		t.Fatalf("expected 2 chunked DELETE calls and deleted=2, got calls=%d deleted=%d", deleteCalls, deleted)
	}
}
