package integration

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/vesforge/outbox/store/postgres"
)

func TestPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}

	store, err := postgres.New(db, postgres.WithSchema("outbox_it"), postgres.WithTablePrefix("it"))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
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

	var ledgerCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_it.it_outbox_schema_migrations`).Scan(&ledgerCount); err != nil {
		t.Fatalf("query outbox_schema_migrations: %v", err)
	}
	if ledgerCount != 3 {
		t.Fatalf("expected 3 recorded migrations in outbox_schema_migrations, got %d", ledgerCount)
	}

	reset := func(t *testing.T) {
		t.Helper()
		for _, table := range []string{
			"outbox_it.it_outbox_messages",
			"outbox_it.it_inbox_messages",
			"outbox_it.it_idempotency_keys",
		} {
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
				t.Fatalf("TRUNCATE %s: %v", table, err)
			}
		}
	}

	runStoreSuite(t, db, store.Outbox(), store.Inbox(), store.Idempotency(), reset)
}
