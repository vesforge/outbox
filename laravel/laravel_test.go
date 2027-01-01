package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/db"
	"go.laravel.com/web"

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

type mockTx struct{ conn *mockConn }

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

type stubDriver struct {
	scheme  string
	dialect db.Dialect
	state   *mockDBState
}

func (d stubDriver) Schemes() []string { return []string{d.scheme} }
func (d stubDriver) Open(db.Config) (*sql.DB, db.Dialect, error) {
	return sql.OpenDB(&mockConnector{state: d.state}), d.dialect, nil
}
func (d stubDriver) Failure(error) db.Failure { return db.OtherFailure }
func (d stubDriver) Code(error) string        { return "" }

func openStubDB(t *testing.T, scheme string, dialect db.Dialect, state *mockDBState) *db.DB {
	t.Helper()
	conn, err := db.Open(db.Config{URL: scheme + "://stub/test"}, stubDriver{
		scheme:  scheme,
		dialect: dialect,
		state:   state,
	})
	if err != nil {
		t.Fatalf("db.Open(%s): %v", scheme, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type publisherFunc func(context.Context, core.Record) error

func (f publisherFunc) Publish(ctx context.Context, rec core.Record) error { return f(ctx, rec) }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }
func (e errReader) Close() error             { return nil }

type erroringIdemStore struct {
	core.MemoryStore
	completeErr error
	releaseErr  error
}

func (s *erroringIdemStore) Complete(ctx context.Context, scope, key, lockToken string, status int, headers http.Header, body []byte, expiresAt time.Time) error {
	if s.completeErr != nil {
		return s.completeErr
	}
	return s.MemoryStore.Complete(ctx, scope, key, lockToken, status, headers, body, expiresAt)
}

func (s *erroringIdemStore) Release(ctx context.Context, scope, key, lockToken string) error {
	if s.releaseErr != nil {
		return s.releaseErr
	}
	return s.MemoryStore.Release(ctx, scope, key, lockToken)
}

func TestInterfaceCompliance(t *testing.T) {
	var _ laravel.Package = New(Config{})
	var _ laravel.Command = (*relayCommand)(nil)
	var _ laravel.Command = (*pruneCommand)(nil)
}

func TestPackageRegisterValidation(t *testing.T) {
	if err := (*Package)(nil).Register(nil); err != nil {
		t.Fatalf("expected nil Package Register(nil) to return nil, got %v", err)
	}
	if mw := (*Package)(nil).Middleware(); mw.Connection != "" || mw.Schema != "" || mw.TablePrefix != "" {
		t.Fatalf("expected zero Middleware from nil Package, got %+v", mw)
	}
	if _, err := (*Package)(nil).Publish(context.Background(), core.Message{Topic: "t"}); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable from nil Package Publish, got %v", err)
	}
	if _, err := (*Package)(nil).ProcessInbox(context.Background(), "g", "m", "t", nil); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable from nil Package ProcessInbox, got %v", err)
	}
	if err := New(Config{}).Register(nil); err != nil {
		t.Fatalf("expected Register(nil) with valid config to return nil, got %v", err)
	}
	if err := New(Config{Schema: "bad;schema"}).Register(nil); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for schema, got %v", err)
	}
	if err := New(Config{TablePrefix: strings.Repeat("p", 21)}).Register(nil); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >20-byte prefix, got %v", err)
	}
	mw := New(Config{Connection: "reporting", Schema: "app", TablePrefix: "ob"}).Middleware()
	if mw.Connection != "reporting" || mw.Schema != "app" || mw.TablePrefix != "ob" {
		t.Fatalf("unexpected middleware config: %+v", mw)
	}
}

func TestStoresFromContextAndMigrationAcrossDialects(t *testing.T) {
	// Missing DB returns ErrDatabaseUnavailable instead of panicking.
	if _, err := StoresFromContext(context.Background(), Config{}); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable, got %v", err)
	}
	if err := migrateFromContext(context.Background(), Config{}); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable from migrate, got %v", err)
	}

	// Postgres
	pgState := &mockDBState{}
	pgDB := openStubDB(t, "pgstub", db.Postgres, pgState)
	pgCtx := pgDB.Context(context.Background())
	pgStores, err := StoresFromContext(pgCtx, Config{Schema: "logistics", TablePrefix: "lg"})
	if err != nil {
		t.Fatalf("StoresFromContext(postgres): %v", err)
	}
	if pgStores.Outbox() == nil || pgStores.Inbox() == nil || pgStores.Idempotency() == nil {
		t.Fatal("expected non-nil store handles for postgres")
	}
	if err := migrateFromContext(pgCtx, Config{Schema: "logistics", TablePrefix: "lg"}); err != nil {
		t.Fatalf("migrateFromContext(postgres): %v", err)
	}
	if len(pgState.queries) != 20 {
		t.Fatalf("expected 20 postgres migration statements, got %d", len(pgState.queries))
	}

	// MySQL & MariaDB
	for _, tc := range []struct {
		scheme  string
		dialect db.Dialect
	}{
		{"mysqlstub", db.MySQL},
		{"mariastub", db.MariaDB},
	} {
		state := &mockDBState{
			queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				if strings.Contains(query, "GET_LOCK") || strings.Contains(query, "RELEASE_LOCK") {
					return &mockRows{cols: []string{"l"}, data: [][]driver.Value{{int64(1)}}}, nil
				}
				return &mockRows{}, nil
			},
		}
		conn := openStubDB(t, tc.scheme, tc.dialect, state)
		ctx := conn.Context(context.Background())
		if _, err := StoresFromContext(ctx, Config{Schema: "custom"}); !errors.Is(err, ErrSchemaUnsupported) {
			t.Fatalf("StoresFromContext(%s) with Schema expected ErrSchemaUnsupported, got %v", tc.scheme, err)
		}
		if err := migrateFromContext(ctx, Config{Schema: "custom"}); !errors.Is(err, ErrSchemaUnsupported) {
			t.Fatalf("migrateFromContext(%s) with Schema expected ErrSchemaUnsupported, got %v", tc.scheme, err)
		}
		stores, err := StoresFromContext(ctx, Config{TablePrefix: "lg"})
		if err != nil {
			t.Fatalf("StoresFromContext(%s): %v", tc.scheme, err)
		}
		if stores.Outbox() == nil || stores.Inbox() == nil || stores.Idempotency() == nil {
			t.Fatalf("expected non-nil stores for %s", tc.scheme)
		}
		if err := migrateFromContext(ctx, Config{TablePrefix: "lg"}); err != nil {
			t.Fatalf("migrateFromContext(%s): %v", tc.scheme, err)
		}
		if len(state.queries) != 6 {
			t.Fatalf("expected 6 queries (lock + 4 DDL + unlock) for %s, got %d", tc.scheme, len(state.queries))
		}
	}

	// SQLite is unsupported.
	sqDB := openStubDB(t, "sqlitestub", db.SQLite, &mockDBState{})
	sqCtx := sqDB.Context(context.Background())
	if _, err := StoresFromContext(sqCtx, Config{}); !errors.Is(err, ErrUnsupportedDialect) {
		t.Fatalf("expected ErrUnsupportedDialect from StoresFromContext, got %v", err)
	}
	if err := migrateFromContext(sqCtx, Config{}); !errors.Is(err, ErrUnsupportedDialect) {
		t.Fatalf("expected ErrUnsupportedDialect from migrateFromContext, got %v", err)
	}
}

func TestTxIsolationAndPackagePublishInbox(t *testing.T) {
	defaultState := &mockDBState{}
	defaultDB := openStubDB(t, "pgdef", db.Postgres, defaultState)
	otherState := &mockDBState{}
	otherDB := openStubDB(t, "pgother", db.Postgres, otherState)

	// Build stores bound to defaultDB.
	defaultCtx := defaultDB.Context(context.Background())
	stores, err := StoresFromContext(defaultCtx, Config{})
	if err != nil {
		t.Fatalf("StoresFromContext: %v", err)
	}

	// Active tx on defaultDB MUST be joined.
	err = db.Transaction(defaultCtx, func(txCtx context.Context) error {
		return stores.Outbox().Insert(txCtx, core.Record{
			ID: "id-1", Topic: "t.1", Status: core.StatusPending, MaxAttempts: 3,
			AvailableAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
		})
	})
	if err != nil {
		t.Fatalf("tx insert on defaultDB: %v", err)
	}
	if len(defaultState.queries) == 0 || !defaultState.queries[0].inTx {
		t.Fatalf("expected insert on defaultDB to run inside defaultDB tx: %+v", defaultState.queries)
	}

	// Active tx on otherDB ("reporting") MUST NOT leak into defaultDB's store!
	defaultState.queries = nil
	err = db.Transaction(otherDB.Context(context.Background()), func(otherTxCtx context.Context) error {
		return stores.Outbox().Insert(otherTxCtx, core.Record{
			ID: "id-2", Topic: "t.2", Status: core.StatusPending, MaxAttempts: 3,
			AvailableAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
		})
	})
	if err != nil {
		t.Fatalf("tx insert on otherDB: %v", err)
	}
	if len(defaultState.queries) != 1 || defaultState.queries[0].inTx {
		t.Fatalf("expected insert with otherDB tx context NOT to leak into defaultDB tx: %+v", defaultState.queries)
	}

	// Exported TxExtractor checks core.TxFromContext, no tx, and default DB tx.
	ext := TxExtractor("")
	if ext(context.Background()) != nil {
		t.Fatal("expected nil when no tx in context")
	}
	txObj, _ := defaultDB.Pool().BeginTx(context.Background(), nil)
	defer func() { _ = txObj.Rollback() }()
	if got := ext(core.WithTx(context.Background(), txObj)); got != txObj {
		t.Fatal("expected core.TxFromContext tx returned")
	}
	_ = db.Transaction(defaultCtx, func(txCtx context.Context) error {
		if ext(txCtx) == nil {
			t.Fatal("expected active tx extracted from laravel db.Transaction context")
		}
		return nil
	})

	// Package.Publish and Package.ProcessInbox delegate cleanly.
	pkg := New(Config{})
	if id, err := pkg.Publish(defaultCtx, core.Message{Topic: "order.created", Payload: []byte(`{}`)}); err != nil || id == "" {
		t.Fatalf("Package.Publish: id=%q err=%v", id, err)
	}
	var ran bool
	executed, err := pkg.ProcessInbox(defaultCtx, "grp", "msg-1", "order.created", func(context.Context) error {
		ran = true
		return nil
	})
	if err != nil || !executed || !ran {
		t.Fatalf("Package.ProcessInbox: executed=%v ran=%v err=%v", executed, ran, err)
	}
}

func TestAsCommittedAndPoolScopedTxExtraction(t *testing.T) {
	defaultState := &mockDBState{}
	defaultDB := openStubDB(t, "pgacdef", db.Postgres, defaultState)
	otherState := &mockDBState{}
	otherDB := openStubDB(t, "pgacother", db.Postgres, otherState)

	// Simulate laraveltest.RefreshDatabase: Begin() + AsCommitted() puts a transaction
	// on ctx with conn.InTransaction() == true while db.InTransaction(ctx) is false.
	txDB, err := defaultDB.Begin(context.Background())
	if err != nil {
		t.Fatalf("defaultDB.Begin: %v", err)
	}
	defer func() { _ = txDB.Rollback(context.Background()) }()
	committedCtx := txDB.AsCommitted().Context(context.Background())
	if db.InTransaction(committedCtx) {
		t.Fatal("expected db.InTransaction(committedCtx) to be false for AsCommitted test context")
	}

	stores, err := StoresFromContext(committedCtx, Config{})
	if err != nil {
		t.Fatalf("StoresFromContext(AsCommitted): %v", err)
	}
	if err := stores.Outbox().Insert(committedCtx, core.Record{
		ID: "ac-1", Topic: "t.ac", Status: core.StatusPending, MaxAttempts: 3,
		AvailableAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("Insert in AsCommitted tx: %v", err)
	}
	if len(defaultState.queries) != 1 || !defaultState.queries[0].inTx {
		t.Fatalf("expected StoresFromContext insert inside AsCommitted tx, got %+v", defaultState.queries)
	}

	// Exported TxExtractor("") also recognizes AsCommitted transactions.
	if got := TxExtractor("")(committedCtx); got == nil {
		t.Fatal("expected TxExtractor(\"\") to extract AsCommitted transaction")
	}

	// An AsCommitted transaction on another pool must NOT leak into defaultDB's stores.
	otherTxDB, err := otherDB.Begin(context.Background())
	if err != nil {
		t.Fatalf("otherDB.Begin: %v", err)
	}
	defer func() { _ = otherTxDB.Rollback(context.Background()) }()
	otherCommittedCtx := otherTxDB.AsCommitted().Context(context.Background())

	defaultState.queries = nil
	if err := stores.Outbox().Insert(otherCommittedCtx, core.Record{
		ID: "ac-2", Topic: "t.other", Status: core.StatusPending, MaxAttempts: 3,
		AvailableAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("Insert with other AsCommitted ctx: %v", err)
	}
	if len(defaultState.queries) != 1 || defaultState.queries[0].inTx {
		t.Fatalf("expected other pool AsCommitted tx NOT to leak into defaultDB store, got %+v", defaultState.queries)
	}
}

func TestRelayAndPruneCommands(t *testing.T) {
	var out bytes.Buffer
	con := console.New(strings.NewReader(""), &out, &out)

	// relayCommand metadata & guards.
	rc := &relayCommand{cfg: Config{}}
	if rc.Name() != "outbox:relay" || rc.Description() == "" || !rc.LongRunning() {
		t.Fatalf("unexpected relayCommand metadata")
	}
	if err := rc.Run(context.Background(), con); !errors.Is(err, core.ErrNilPublisher) {
		t.Fatalf("expected ErrNilPublisher, got %v", err)
	}
	rc.cfg.Publisher = publisherFunc(func(context.Context, core.Record) error { return nil })
	if err := rc.Run(context.Background(), con); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable, got %v", err)
	}

	pgState := &mockDBState{}
	pgDB := openStubDB(t, "pgcmd", db.Postgres, pgState)
	pgCtx := pgDB.Context(context.Background())

	rc.cfg.WorkerID = "w-test"
	rc.cfg.BatchSize = 10
	rc.cfg.PollInterval = 10 * time.Millisecond
	rc.cfg.LeaseDuration = 5 * time.Second
	rc.cfg.PublishTimeout = 2 * time.Second
	rc.cfg.BaseBackoff = time.Second
	rc.cfg.MaxBackoff = 10 * time.Second
	runCtx, cancel := context.WithCancel(pgCtx)
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	if err := rc.Run(runCtx, con); err != nil {
		t.Fatalf("relayCommand.Run should return nil on cancel, got %v", err)
	}

	// pruneCommand metadata, Flags, batch loop, and correct cutoffs (now for inbox/idempotency).
	var mu sync.Mutex
	var outboxCalls, inboxCalls, idemCalls int
	var outboxCutoffArg, inboxCutoffArg, idemCutoffArg time.Time
	pruneState := &mockDBState{
		execFn: func(query string, args []driver.NamedValue, _ bool) (driver.Result, error) {
			mu.Lock()
			defer mu.Unlock()
			cutoff, _ := args[0].Value.(time.Time)
			switch {
			case strings.Contains(query, `"outbox_messages"`):
				outboxCalls++
				outboxCutoffArg = cutoff
				if outboxCalls == 1 {
					return driver.RowsAffected(2), nil // equals limit=2 -> loops again
				}
				return driver.RowsAffected(1), nil
			case strings.Contains(query, `"inbox_messages"`):
				inboxCalls++
				inboxCutoffArg = cutoff
				return driver.RowsAffected(1), nil
			case strings.Contains(query, `"idempotency_keys"`):
				idemCalls++
				idemCutoffArg = cutoff
				return driver.RowsAffected(1), nil
			}
			return driver.RowsAffected(0), nil
		},
	}
	pruneDB := openStubDB(t, "pgprune", db.Postgres, pruneState)
	pc := &pruneCommand{cfg: Config{PruneAfter: 24 * time.Hour}}
	if pc.Name() != "outbox:prune" || pc.Description() == "" {
		t.Fatal("unexpected pruneCommand metadata")
	}
	fs := flag.NewFlagSet("outbox:prune", flag.ContinueOnError)
	pc.Flags(fs)
	if err := fs.Parse([]string{"-limit=2", "-older-than=48h"}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	before := time.Now().UTC()
	if err := pc.Run(pruneDB.Context(context.Background()), con); err != nil {
		t.Fatalf("pruneCommand.Run: %v", err)
	}
	after := time.Now().UTC()

	if outboxCalls != 2 || inboxCalls != 1 || idemCalls != 1 {
		t.Fatalf("expected batched outbox=2 inbox=1 idem=1, got %d/%d/%d", outboxCalls, inboxCalls, idemCalls)
	}
	// Inbox and Idempotency must use `now` (NOT now - 48h).
	if inboxCutoffArg.Before(before.Add(-time.Second)) || inboxCutoffArg.After(after.Add(time.Second)) {
		t.Fatalf("expected inbox cutoff ~= now, got %v", inboxCutoffArg)
	}
	if idemCutoffArg.Before(before.Add(-time.Second)) || idemCutoffArg.After(after.Add(time.Second)) {
		t.Fatalf("expected idempotency cutoff ~= now, got %v", idemCutoffArg)
	}
	// Outbox must use `now - 48h`.
	if outboxCutoffArg.After(before.Add(-47 * time.Hour)) {
		t.Fatalf("expected outbox cutoff ~48h ago, got %v", outboxCutoffArg)
	}
	if !strings.Contains(out.String(), "Pruned outbox=3 inbox=1 idempotency=1") {
		t.Fatalf("unexpected prune output: %s", out.String())
	}
}

func TestIdempotencyMiddlewareSafeMethodPassesThrough(t *testing.T) {
	store := core.NewMemoryStore()
	mw := Idempotency{Store: store, RequireKey: true}

	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace} {
		var calls int
		req := &web.Request{Request: httptest.NewRequest(method, "/api/v1/shipments", nil)}
		res := mw.Handle(req, func(*web.Request) *web.Response {
			calls++
			return &web.Response{Status: http.StatusOK, Body: []byte(`{"ok":true}`)}
		})
		if calls != 1 || res.Status != http.StatusOK {
			t.Fatalf("expected %s passthrough with 200, got calls=%d status=%d", method, calls, res.Status)
		}
	}
}

func TestIdempotencyMiddlewareReplayPayloadMismatchAnd5xx(t *testing.T) {
	store := core.NewMemoryStore()
	mw := Idempotency{
		Store:        store,
		TTL:          time.Hour,
		LockDuration: 30 * time.Second,
	}

	var calls atomic.Int32
	next := func(*web.Request) *web.Response {
		calls.Add(1)
		return &web.Response{
			Status: http.StatusCreated,
			Header: http.Header{
				"Content-Type": []string{"application/json"},
				"Date":         []string{"Sun, 27 Dec 2026 00:00:00 GMT"},
				"Connection":   []string{"X-Hop"},
				"X-Hop":        []string{"drop"},
			},
			Body: []byte(`{"shipment_id":"shp-1"}`),
		}
	}

	httpReq1 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments?mode=fast", bytes.NewBufferString(`{"cod":1000}`))
	httpReq1.Header.Set("Idempotency-Key", "  k-1  ")
	res1 := mw.Handle(&web.Request{Request: httpReq1}, next)
	if res1.Status != http.StatusCreated || calls.Load() != 1 {
		t.Fatalf("first POST expected 201 and 1 call, got status=%d calls=%d", res1.Status, calls.Load())
	}

	httpReq2 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments?mode=fast", bytes.NewBufferString(`{"cod":1000}`))
	httpReq2.Header.Set("Idempotency-Key", "k-1")
	res2 := mw.Handle(&web.Request{Request: httpReq2}, next)
	if res2.Status != http.StatusCreated || res2.Header.Get("X-Idempotent-Replayed") != "true" || calls.Load() != 1 {
		t.Fatalf("replay expected 201/replayed/1 call, got status=%d replayed=%q calls=%d",
			res2.Status, res2.Header.Get("X-Idempotent-Replayed"), calls.Load())
	}
	if res2.Header.Get("Date") != "" || res2.Header.Get("X-Hop") != "" {
		t.Fatalf("expected hop-by-hop and Date filtered on replay, got %+v", res2.Header)
	}

	// Same key, different query string -> 422.
	httpReqQ := httptest.NewRequest(http.MethodPost, "/api/v1/shipments?mode=slow", bytes.NewBufferString(`{"cod":1000}`))
	httpReqQ.Header.Set("Idempotency-Key", "k-1")
	if resQ := mw.Handle(&web.Request{Request: httpReqQ}, next); resQ.Status != http.StatusUnprocessableEntity {
		t.Fatalf("query mismatch expected 422, got %d", resQ.Status)
	}

	// Same key with different payload returns 422.
	httpReq3 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments?mode=fast", bytes.NewBufferString(`{"cod":2000}`))
	httpReq3.Header.Set("Idempotency-Key", "k-1")
	if res3 := mw.Handle(&web.Request{Request: httpReq3}, next); res3.Status != http.StatusUnprocessableEntity {
		t.Fatalf("mismatch expected 422, got %d", res3.Status)
	}

	// 5xx response is never cached; retry succeeds.
	var errCalls atomic.Int32
	flakyNext := func(*web.Request) *web.Response {
		if errCalls.Add(1) == 1 {
			return &web.Response{Status: http.StatusInternalServerError, Body: []byte("boom")}
		}
		return &web.Response{Status: http.StatusOK, Body: []byte("ok")}
	}
	r4 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	r4.Header.Set("Idempotency-Key", "k-5xx")
	if res4 := mw.Handle(&web.Request{Request: r4}, flakyNext); res4.Status != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", res4.Status)
	}
	r5 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	r5.Header.Set("Idempotency-Key", "k-5xx")
	if res5 := mw.Handle(&web.Request{Request: r5}, flakyNext); res5.Status != http.StatusOK || errCalls.Load() != 2 {
		t.Fatalf("expected 200 after retry, got status=%d calls=%d", res5.Status, errCalls.Load())
	}
}

func TestIdempotencyMiddlewareEdgeCases(t *testing.T) {
	store := core.NewMemoryStore()
	var errBuf bytes.Buffer
	mw := Idempotency{
		Store:                store,
		MaxBodyBytes:         16,
		MaxResponseBodyBytes: 16,
		RequireKey:           true,
		ScopeFunc:            func(r *web.Request) string { return "tenant:" + r.URL.Path },
		Logger:               slog.New(slog.NewTextHandler(&errBuf, nil)),
	}

	// Missing key with RequireKey=true -> 400.
	rMissing := httptest.NewRequest(http.MethodPost, "/a", nil)
	if res := mw.Handle(&web.Request{Request: rMissing}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing key, got %d", res.Status)
	}

	// Whitespace / oversized keys -> 400.
	for _, k := range []string{"   ", strings.Repeat("k", 256)} {
		r := httptest.NewRequest(http.MethodPost, "/a", nil)
		r.Header.Set("Idempotency-Key", k)
		if res := mw.Handle(&web.Request{Request: r}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusBadRequest {
			t.Fatalf("expected 400 for bad key, got %d", res.Status)
		}
	}

	// Missing store and no DB in context -> 500.
	noStore := Idempotency{}
	rNoStore := httptest.NewRequest(http.MethodPost, "/a", nil)
	rNoStore.Header.Set("Idempotency-Key", "k-ns")
	if res := noStore.Handle(&web.Request{Request: rNoStore}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusInternalServerError {
		t.Fatalf("expected 500 without store/db, got %d", res.Status)
	}

	// Body too large -> 413, timeout -> 408, read err -> 400.
	rBig := httptest.NewRequest(http.MethodPost, "/a", bytes.NewBufferString(strings.Repeat("x", 32)))
	rBig.Header.Set("Idempotency-Key", "k-big")
	if res := mw.Handle(&web.Request{Request: rBig}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", res.Status)
	}
	rTo := httptest.NewRequest(http.MethodPost, "/a", errReader{err: context.DeadlineExceeded})
	rTo.Header.Set("Idempotency-Key", "k-to")
	if res := mw.Handle(&web.Request{Request: rTo}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", res.Status)
	}
	rReadErr := httptest.NewRequest(http.MethodPost, "/a", errReader{err: errors.New("eof")})
	rReadErr.Header.Set("Idempotency-Key", "k-re")
	if res := mw.Handle(&web.Request{Request: rReadErr}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", res.Status)
	}

	// Cookie, oversized response, nil response, and streamed/file responses all release the key (not cached).
	tmpFile := filepath.Join(t.TempDir(), "sample.txt")
	if err := os.WriteFile(tmpFile, []byte("hello"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	var calls int
	releaseCases := []struct {
		name string
		key  string
		resp *web.Response
	}{
		{"nil response", "k-nil", nil},
		{"cookies", "k-cookie", web.Text("ok").WithCookie(&http.Cookie{Name: "a", Value: "b"})},
		{"raw Set-Cookie header", "k-raw-cookie", &web.Response{
			Status: http.StatusOK,
			Header: http.Header{"Set-Cookie": []string{"sid=abc; HttpOnly"}},
			Body:   []byte("ok"),
		}},
		{"oversized body", "k-big-resp", web.Text(strings.Repeat("z", 32))},
		{"streamed attachment", "k-stream", &web.Response{
			Status: http.StatusOK,
			Header: http.Header{"Content-Disposition": []string{"attachment; filename=a.csv"}},
			Body:   nil,
		}},
		{"sse stream", "k-sse", &web.Response{
			Status: http.StatusOK,
			Header: http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:   nil,
		}},
		{"web.Stream", "k-web-stream", web.Stream(func(w io.Writer) error {
			_, err := w.Write([]byte("chunk"))
			return err
		})},
		{"web.StreamJSON", "k-web-stream-json", web.StreamJSON(func(yield func(int, error) bool) {
			yield(1, nil)
		})},
		{"web.File", "k-web-file", web.File(tmpFile)},
	}
	for _, tc := range releaseCases {
		t.Run(tc.name, func(t *testing.T) {
			calls = 0
			next := func(*web.Request) *web.Response { calls++; return tc.resp }
			for range 2 {
				r := httptest.NewRequest(http.MethodPost, "/a", bytes.NewBufferString("ok"))
				r.Header.Set("Idempotency-Key", tc.key)
				_ = mw.Handle(&web.Request{Request: r}, next)
			}
			if calls != 2 {
				t.Fatalf("expected %s NOT to be cached (2 calls), got %d", tc.name, calls)
			}
		})
	}

	// 204 No Content with nil Body remains cacheable.
	var noContentCalls int
	noContentNext := func(*web.Request) *web.Response {
		noContentCalls++
		return &web.Response{Status: http.StatusNoContent}
	}
	for range 2 {
		r := httptest.NewRequest(http.MethodPost, "/a", bytes.NewBufferString("ok"))
		r.Header.Set("Idempotency-Key", "k-204")
		_ = mw.Handle(&web.Request{Request: r}, noContentNext)
	}
	if noContentCalls != 1 {
		t.Fatalf("expected 204 No Content to be cached (1 call), got %d", noContentCalls)
	}

	// In-progress conflict returns 409 with Retry-After: 1.
	now := time.Now().UTC()
	_, _ = store.Acquire(context.Background(), "tenant:/a", "k-busy", hashRequest(http.MethodPost, "/a", "", []byte("ok")), now, now.Add(time.Minute), now.Add(time.Hour))
	rBusy := httptest.NewRequest(http.MethodPost, "/a", bytes.NewBufferString("ok"))
	rBusy.Header.Set("Idempotency-Key", "k-busy")
	resBusy := mw.Handle(&web.Request{Request: rBusy}, func(*web.Request) *web.Response { return web.Text("ok") })
	if resBusy.Status != http.StatusConflict || resBusy.Header.Get("Retry-After") != "1" {
		t.Fatalf("expected 409 + Retry-After: 1, got status=%d retry=%q", resBusy.Status, resBusy.Header.Get("Retry-After"))
	}

	// OnError & Logger callbacks fire on Complete / Release failures.
	var gotErr atomic.Int32
	errStore := &erroringIdemStore{
		MemoryStore: *core.NewMemoryStore(),
		completeErr: errors.New("write failed"),
		releaseErr:  errors.New("delete failed"),
	}
	mwErr := Idempotency{
		Store:   errStore,
		OnError: func(error) { gotErr.Add(1) },
	}
	rErr1 := httptest.NewRequest(http.MethodPost, "/err", nil)
	rErr1.Header.Set("Idempotency-Key", "k-err-1")
	_ = mwErr.Handle(&web.Request{Request: rErr1}, func(*web.Request) *web.Response { return web.Text("ok") })
	rErr2 := httptest.NewRequest(http.MethodPost, "/err", nil)
	rErr2.Header.Set("Idempotency-Key", "k-err-2")
	_ = mwErr.Handle(&web.Request{Request: rErr2}, func(*web.Request) *web.Response { return &web.Response{Status: 500} })
	if gotErr.Load() != 2 {
		t.Fatalf("expected 2 OnError callbacks (Complete + Release), got %d", gotErr.Load())
	}

	// Logger path when OnError is nil.
	mwErr.OnError = nil
	mwErr.Logger = slog.New(slog.NewTextHandler(&errBuf, nil))
	rErr3 := httptest.NewRequest(http.MethodPost, "/err", nil)
	rErr3.Header.Set("Idempotency-Key", "k-err-3")
	_ = mwErr.Handle(&web.Request{Request: rErr3}, func(*web.Request) *web.Response { return web.Text("ok") })
	if !strings.Contains(errBuf.String(), "write failed") {
		t.Fatalf("expected logged complete error, got %q", errBuf.String())
	}
}

func TestRound3LaravelIdempotencyAndEndedTx(t *testing.T) {
	// Cross-method / cross-route replay under custom ScopeFunc returns 422.
	store := core.NewMemoryStore()
	mw := Idempotency{
		Store:     store,
		ScopeFunc: func(*web.Request) string { return "tenant-1" },
	}
	r1 := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(`{"id":1}`))
	r1.Header.Set("Idempotency-Key", "shared")
	if res := mw.Handle(&web.Request{Request: r1}, func(*web.Request) *web.Response {
		return &web.Response{Status: http.StatusCreated, Body: []byte("ok")}
	}); res.Status != http.StatusCreated {
		t.Fatalf("expected 201, got %d", res.Status)
	}
	r2 := httptest.NewRequest(http.MethodDelete, "/orders", bytes.NewBufferString(`{"id":1}`))
	r2.Header.Set("Idempotency-Key", "shared")
	if res := mw.Handle(&web.Request{Request: r2}, func(*web.Request) *web.Response {
		return &web.Response{Status: http.StatusCreated, Body: []byte("ok")}
	}); res.Status != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on cross-method replay, got %d", res.Status)
	}

	// *web.Error{Status: 413} from web.Limits.Body must return 413, not 400.
	r413 := httptest.NewRequest(http.MethodPost, "/orders", errReader{err: &web.Error{Status: http.StatusRequestEntityTooLarge, Message: "too large"}})
	r413.Header.Set("Idempotency-Key", "k-413")
	if res := mw.Handle(&web.Request{Request: r413}, func(*web.Request) *web.Response { return web.Text("ok") }); res.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for *web.Error 413, got %d", res.Status)
	}

	// Ended Laravel transaction must surface db.ErrTransactionEnded rather than falling back to pool.
	pgDrv := &stubDriver{scheme: "testpgend", dialect: db.Postgres}
	app, err := laravel.New(laravel.Options{
		Env:     config.NewEnv(nil),
		Drivers: []db.Driver{pgDrv},
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Database.URL = "testpgend://localhost/app"
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()
	appCtx := app.Context(context.Background())
	var endedCtx context.Context
	if err := db.Transaction(appCtx, func(txCtx context.Context) error {
		endedCtx = txCtx
		return nil
	}); err != nil {
		t.Fatalf("db.Transaction: %v", err)
	}
	st, err := StoresFromContext(appCtx, Config{})
	if err != nil {
		t.Fatalf("StoresFromContext: %v", err)
	}
	if _, err := st.Inbox().RecordIfAbsent(endedCtx, "g", "m", "t", time.Now(), time.Now().Add(time.Hour)); !errors.Is(err, db.ErrTransactionEnded) {
		t.Fatalf("expected ErrTransactionEnded on stale txCtx, got %v", err)
	}
}
