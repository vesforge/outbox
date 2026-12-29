package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/outbox/core"
)

func TestIdempotencyAcquireUsesReadCommitted(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{"request_hash", "status", "response_status", "response_headers", "response_body", "locked_until", "expires_at"}
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Result, error) {
			if strings.Contains(query, "INSERT INTO") && !inTx {
				return nil, errDupKey
			}
			return driver.RowsAffected(1), nil
		},
		queryFn: func(string, []driver.NamedValue, bool) (driver.Rows, error) {
			return &mockRows{cols: cols, data: [][]driver.Value{{
				"hash", "in_progress", int64(0), []byte(`{}`), nil, now.Add(-time.Second), now.Add(time.Hour),
			}}}, nil
		},
	}
	store, _ := New(newMockSQLDB(t, state))
	if _, err := store.Idempotency().Acquire(context.Background(), "s", "k", "hash", now, now.Add(time.Minute), now.Add(time.Hour)); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(state.txOpts) == 0 {
		t.Fatal("expected acquire to open a transaction")
	}
	for _, o := range state.txOpts {
		if o.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
			t.Fatalf("expected READ COMMITTED, got %+v", state.txOpts)
		}
	}
}

func TestClaimBatchChunksUpdateAndDeadLetterOps(t *testing.T) {
	now := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	cols := []string{
		"id", "topic", "aggregate_key", "payload", "headers",
		"status", "attempts", "max_attempts", "available_at",
		"locked_until", "locked_by", "last_error", "created_at", "published_at",
	}
	total := mysqlDeleteChunkSize + 1
	var calls int
	state := &mockDBState{
		queryFn: func(string, []driver.NamedValue, bool) (driver.Rows, error) {
			calls++
			if calls > 1 {
				return &mockRows{cols: cols}, nil
			}
			data := make([][]driver.Value, total)
			for i := range data {
				data[i] = []driver.Value{
					"m-" + strings.Repeat("0", 4) + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('a'+(i/676)%26)),
					"t", "", []byte(`{}`), []byte(`{}`), "pending", int64(0), int64(5), now, nil, "", "", now, nil,
				}
			}
			return &mockRows{cols: cols, data: data}, nil
		},
	}
	store, _ := New(newMockSQLDB(t, state))
	if _, err := store.Outbox().ClaimBatch(context.Background(), "w", total, time.Minute, now); err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	updates := 0
	for _, q := range state.queries {
		if strings.Contains(q.query, "SET status = 'processing'") {
			updates++
		}
	}
	if updates != 2 {
		t.Fatalf("expected 2 chunked UPDATEs, got %d", updates)
	}

	var affected int64
	dl := &mockDBState{execFn: func(string, []driver.NamedValue, bool) (driver.Result, error) {
		return driver.RowsAffected(affected), nil
	}}
	ds, _ := New(newMockSQLDB(t, dl))
	if err := ds.Outbox().RequeueDead(context.Background(), "m", now); !errors.Is(err, core.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound, got %v", err)
	}
	affected = 2
	if err := ds.Outbox().RequeueDead(context.Background(), "m", now); err != nil {
		t.Fatalf("RequeueDead: %v", err)
	}
	n, err := ds.Outbox().PruneDead(context.Background(), now, 10)
	if err != nil || n != 2 {
		t.Fatalf("PruneDead = %d, %v", n, err)
	}
}
