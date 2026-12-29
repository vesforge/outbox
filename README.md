# vesforge/outbox

Transactional **Outbox**, **Inbox**, and **HTTP Idempotency** building blocks for Go and Laravel Go microservices, logistics platforms, and event-driven systems.

- **Zero external dependencies** in the core module (`github.com/vesforge/outbox`) — standard library only.
- **Multi-module ready**: framework adapters (`laravel/`) and broker drivers (`drivers/*`) live as separate sub-modules so consumers only pull what they use.
- **Embedded SQL migrations** for PostgreSQL and MySQL via `migrations.PostgresFS` and `migrations.MySQLFS`.

## Packages

| Package | Description |
| --- | --- |
| `core` | `Outbox`, `Relayer`, `Inbox`, `HTTPMiddleware`, `DBTX`/`WithTx`, store/publisher interfaces, and `MemoryStore` |
| `store/postgres` | PostgreSQL `database/sql` store (`FOR UPDATE SKIP LOCKED`, schema/prefix options, `Migrate`) |
| `store/mysql` | MySQL 8.0+ / MariaDB 10.6+ `database/sql` store (`FOR UPDATE SKIP LOCKED`, duplicate-key `INSERT`, prefix option, `Migrate`) |
| `migrations` | Embedded PostgreSQL and MySQL DDL (`//go:embed`) |
| `laravel` | Thin `go.laravel.com v0.7.0` adapter sub-module (`laravel.Package`, `Idempotency` middleware, `outbox:relay` & `outbox:prune` CLI) |
| `drivers/nats` | NATS JetStream `core.Publisher` sub-module with `Nats-Msg-Id` deduplication and header propagation |
| `integration` | Real PostgreSQL 16 (`pgx/v5`) & MySQL 8.4 (`go-sql-driver/mysql`) integration test suite run in CI |

## Quick Start

```bash
go get github.com/vesforge/outbox
```

```go
pgStore, err := postgres.New(sqlDB, postgres.WithSchema("logistics"))
err = pgStore.Migrate(ctx)

ob, err := core.NewOutbox(pgStore.Outbox())

// Inside your database transaction:
tx, err := sqlDB.BeginTx(ctx, nil)
txCtx := core.WithTx(ctx, tx)
_, err = ob.Publish(txCtx, core.Message{
    Topic:        "shipment.created",
    AggregateKey: "shp-1001",
    Payload:      []byte(`{"id":"shp-1001"}`),
})
err = tx.Commit()

relayer, err := core.NewRelayer(pgStore.Outbox(), myPublisher, core.WithBatchSize(50))
_, err = relayer.PollOnce(ctx)
```

For MySQL 8.0+ or MariaDB 10.6+, swap in `mysql.New(sqlDB, mysql.WithTablePrefix("logistics"))`.
Ensure your MySQL/MariaDB DSN includes `?parseTime=true&loc=UTC` so `DATETIME(6)` columns scan as UTC `time.Time` values.

### HTTP Idempotency Middleware

> **Security:** on authenticated routes `ScopeFunc` **MUST** include the tenant or
> user identity (e.g. `"user:42 POST /orders"`), and the middleware **MUST** run
> after authentication. The default scope (method + path) is shared by all callers,
> so without an identity component different users reusing the same
> `Idempotency-Key` and payload would receive each other's cached responses.

```go
handler := core.HTTPMiddleware(core.IdempotencyConfig{
    Store:        pgStore.Idempotency(),
    HeaderName:   "Idempotency-Key",
    TTL:          24 * time.Hour,
    LockDuration: 30 * time.Second,
})(myHandler)
```

## Roadmap

- **v0.1.0 (Pre-release)**: Core Outbox, Relayer (leases, exponential backoff, DLQ), Inbox deduplication, HTTP Idempotency middleware, `store/postgres` & `store/mysql` (`database/sql`), embedded migrations, `laravel/` sub-module (`go.laravel.com v0.7.0`), `drivers/nats` JetStream publisher, real Postgres 16 & MySQL 8.4 CI integration suite.
- **v0.2.0**: Additional broker drivers (`drivers/kafka`, `drivers/rabbitmq`), OpenTelemetry trace propagation, Prometheus metrics.

## License

MIT — see [LICENSE](LICENSE).
