package integration

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/vesforge/outbox/core"
	"github.com/vesforge/outbox/store/mysql"
)

func testNow() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}

func TestMySQLIntegration(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("MYSQL_DSN not set")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}

	store, err := mysql.New(db, mysql.WithTablePrefix("it"))
	if err != nil {
		t.Fatalf("mysql.New: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// Re-running Migrate sequentially and concurrently must be safe and idempotent.
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate second call: %v", err)
	}
	var migWG sync.WaitGroup
	for range 4 {
		migWG.Add(1)
		go func() {
			defer migWG.Done()
			if err := store.Migrate(ctx); err != nil {
				t.Errorf("concurrent Migrate: %v", err)
			}
		}()
	}
	migWG.Wait()

	reset := func(t *testing.T) {
		t.Helper()
		for _, table := range []string{
			"it_outbox_messages",
			"it_inbox_messages",
			"it_idempotency_keys",
		} {
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
				t.Fatalf("TRUNCATE %s: %v", table, err)
			}
		}
	}

	runStoreSuite(t, db, store.Outbox(), store.Inbox(), store.Idempotency(), reset)

	t.Run("ClientFoundRowsTrue_InboxDedupAndCaseSensitiveIDs", func(t *testing.T) {
		sep := "&"
		if !strings.Contains(dsn, "?") {
			sep = "?"
		}
		cfrDSN := dsn + sep + "clientFoundRows=true"
		cfrDB, err := sql.Open("mysql", cfrDSN)
		if err != nil {
			t.Fatalf("sql.Open clientFoundRows=true: %v", err)
		}
		t.Cleanup(func() { _ = cfrDB.Close() })
		if err := cfrDB.PingContext(ctx); err != nil {
			t.Fatalf("PingContext clientFoundRows=true: %v", err)
		}
		cfrStore, err := mysql.New(cfrDB, mysql.WithTablePrefix("it"))
		if err != nil {
			t.Fatalf("mysql.New clientFoundRows=true: %v", err)
		}

		reset(t)
		in := cfrStore.Inbox()
		ts := testNow()

		// Fresh insert returns true.
		ok, err := in.RecordIfAbsent(ctx, "billing", "Msg-A", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected fresh insert true, got %v err=%v", ok, err)
		}
		// Active duplicate under clientFoundRows=true MUST return false.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-A", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || ok {
			t.Fatalf("expected duplicate false under clientFoundRows=true, got %v err=%v", ok, err)
		}
		// Case-sensitive distinct ID under utf8mb4_bin MUST return true.
		ok, err = in.RecordIfAbsent(ctx, "billing", "msg-a", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected case-distinct msg-a true under utf8mb4_bin, got %v err=%v", ok, err)
		}
		// Expired reclaim returns true.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-A", "order.paid", ts.Add(2*time.Hour), ts.Add(3*time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected expired reclaim true, got %v err=%v", ok, err)
		}
		// Active duplicate immediately after reclaim returns false.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-A", "order.paid", ts.Add(2*time.Hour), ts.Add(3*time.Hour))
		if err != nil || ok {
			t.Fatalf("expected duplicate false after reclaim under clientFoundRows=true, got %v err=%v", ok, err)
		}
	})

	t.Run("ClientFoundRowsFalse_InboxAndAutoIncrementIsolation", func(t *testing.T) {
		sep := "&"
		if !strings.Contains(dsn, "?") {
			sep = "?"
		}
		cfrDSN := dsn + sep + "clientFoundRows=false"
		cfrDB, err := sql.Open("mysql", cfrDSN)
		if err != nil {
			t.Fatalf("sql.Open clientFoundRows=false: %v", err)
		}
		t.Cleanup(func() { _ = cfrDB.Close() })
		cfrDB.SetMaxOpenConns(1)
		cfrStore, err := mysql.New(cfrDB, mysql.WithTablePrefix("it"))
		if err != nil {
			t.Fatalf("mysql.New clientFoundRows=false: %v", err)
		}

		reset(t)
		in := cfrStore.Inbox()
		ts := testNow()

		// Prime LAST_INSERT_ID on the single pooled connection using an AUTO_INCREMENT table.
		if _, err := cfrDB.ExecContext(ctx, `CREATE TEMPORARY TABLE it_ai_probe (id INT AUTO_INCREMENT PRIMARY KEY, v INT)`); err != nil {
			t.Fatalf("create temp table: %v", err)
		}
		if _, err := cfrDB.ExecContext(ctx, `INSERT INTO it_ai_probe (v) VALUES (1), (2)`); err != nil {
			t.Fatalf("insert temp table: %v", err)
		}

		// Fresh insert on same conn must still return true (LastInsertId == 0).
		ok, err := in.RecordIfAbsent(ctx, "billing", "Msg-B", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected fresh insert true after AUTO_INCREMENT=2, got %v err=%v", ok, err)
		}
		// Active duplicate under clientFoundRows=false MUST return false (LAST_INSERT_ID == 2).
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-B", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || ok {
			t.Fatalf("expected duplicate false under clientFoundRows=false, got %v err=%v", ok, err)
		}
		// Fresh insert immediately after duplicate (when LAST_INSERT_ID was 2) must return true.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-D", "order.paid", ts, ts.Add(time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected fresh insert Msg-D true after duplicate (LAST_INSERT_ID=2), got %v err=%v", ok, err)
		}
		// Expired reclaim returns true.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-B", "order.paid", ts.Add(2*time.Hour), ts.Add(3*time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected expired reclaim true under clientFoundRows=false, got %v err=%v", ok, err)
		}
		// Fresh insert immediately after reclaim/duplicate (when connection LAST_INSERT_ID was 1/2) must return true.
		ok, err = in.RecordIfAbsent(ctx, "billing", "Msg-C", "order.paid", ts.Add(2*time.Hour), ts.Add(3*time.Hour))
		if err != nil || !ok {
			t.Fatalf("expected fresh insert Msg-C true after reclaim, got %v err=%v", ok, err)
		}
	})

	t.Run("InboxTransactionalConcurrentExpiredReclaim", func(t *testing.T) {
		reset(t)
		in := store.Inbox()
		ts := testNow()
		// Seed an expired row.
		if ok, err := in.RecordIfAbsent(ctx, "billing", "expired-1", "order.paid", ts.Add(-2*time.Hour), ts.Add(-time.Hour)); err != nil || !ok {
			t.Fatalf("seed expired row: ok=%v err=%v", ok, err)
		}

		const workers = 4
		start := make(chan struct{})
		var winners atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Errorf("BeginTx: %v", err)
					return
				}
				<-start
				ok, err := in.RecordIfAbsent(core.WithTx(ctx, tx), "billing", "expired-1", "order.paid", ts, ts.Add(time.Hour))
				if err != nil {
					_ = tx.Rollback()
					t.Errorf("RecordIfAbsent in tx: %v", err)
					return
				}
				if err := tx.Commit(); err != nil {
					t.Errorf("Commit: %v", err)
					return
				}
				if ok {
					winners.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if got := winners.Load(); got != 1 {
			t.Fatalf("expected exactly 1 winner reclaiming expired row in tx, got %d", got)
		}
	})
}
