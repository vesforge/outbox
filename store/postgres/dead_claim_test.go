package postgres

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/outbox/core"
)

func TestMigrateSkipsAppliedMigrations(t *testing.T) {
	state := &mockDBState{
		queryFn: func(string, []driver.NamedValue, bool) (driver.Rows, error) {
			return &mockRows{cols: []string{"?column?"}, data: [][]driver.Value{{int64(1)}}}, nil
		},
	}
	store, err := New(newMockSQLDB(t, state))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	for _, q := range state.queries {
		if strings.Contains(q.query, "DROP INDEX") || strings.Contains(q.query, "CREATE INDEX") {
			t.Fatalf("applied migrations must not re-run: %s", q.query)
		}
	}
}

func TestClaimBatchChunksExcludeList(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{
		"id", "topic", "aggregate_key", "payload", "headers",
		"status", "attempts", "max_attempts", "available_at",
		"locked_until", "locked_by", "last_error", "created_at", "published_at",
	}
	const total = excludeChunkSize + 1
	var calls int
	var leaseQuery string
	state := &mockDBState{
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			calls++
			if calls == 1 {
				data := make([][]driver.Value, total)
				for i := range data {
					data[i] = []driver.Value{
						fmt.Sprintf("m-%05d", i), "t", "", []byte(`{}`), []byte(`{}`),
						"processing", int64(1), int64(5), now, now.Add(time.Minute), "w", "", now, nil,
					}
				}
				return &mockRows{cols: cols, data: data}, nil
			}
			leaseQuery = query
			return &mockRows{cols: cols}, nil
		},
	}
	store, _ := New(newMockSQLDB(t, state))
	if _, err := store.Outbox().ClaimBatch(context.Background(), "w", total+10, time.Minute, now); err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if got := strings.Count(leaseQuery, "AND id NOT IN ("); got != 2 {
		t.Fatalf("expected 2 chunked NOT IN clauses, got %d", got)
	}
}

func TestRequeueDeadAndPruneDead(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	var affected int64
	state := &mockDBState{
		execFn: func(string, []driver.NamedValue, bool) (driver.Result, error) {
			return driver.RowsAffected(affected), nil
		},
	}
	store, _ := New(newMockSQLDB(t, state))
	ob := store.Outbox()

	if err := ob.RequeueDead(context.Background(), "m-1", now); !errors.Is(err, core.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound, got %v", err)
	}
	affected = 1
	if err := ob.RequeueDead(context.Background(), "m-1", now); err != nil {
		t.Fatalf("RequeueDead: %v", err)
	}
	q := state.queries[len(state.queries)-1].query
	if !strings.Contains(q, "status = 'pending'") || !strings.Contains(q, "attempts = 0") || !strings.Contains(q, "status = 'dead'") {
		t.Fatalf("unexpected requeue query: %s", q)
	}

	affected = 3
	n, err := ob.PruneDead(context.Background(), now, 0)
	if err != nil || n != 3 {
		t.Fatalf("PruneDead = %d, %v", n, err)
	}
	last := state.queries[len(state.queries)-1]
	if !strings.Contains(last.query, "status = 'dead'") || last.args[1].Value != int64(core.DefaultPruneLimit) {
		t.Fatalf("unexpected prune query/args: %s %+v", last.query, last.args)
	}
}

type sqlStateWrapper struct{ err error }

func (e sqlStateWrapper) Error() string { return e.err.Error() }
func (e sqlStateWrapper) Unwrap() error { return e.err }

type codeOnlyErr struct{ Code string }

func (e codeOnlyErr) Error() string { return "code only" }

func TestFindPGSQLStatePrefersSQLState(t *testing.T) {
	// Outer error carries a misleading 5-char Code field; the wrapped error
	// exposes the real SQLSTATE and must win.
	err := fmt.Errorf("wrap: %w", errors.Join(codeOnlyErr{Code: "E0001"}, fakeSQLStateErr{state: "23505", msg: "dup"}))
	code, ok := findPGSQLState(err)
	if !ok || code != "23505" {
		t.Fatalf("got %q, %v", code, ok)
	}
	if code, ok := findPGSQLState(sqlStateWrapper{err: codeOnlyErr{Code: "40001"}}); !ok || code != "40001" {
		t.Fatalf("Code fallback: %q, %v", code, ok)
	}
}
