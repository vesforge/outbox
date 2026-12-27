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
| `store/mysql` | MySQL 8+ `database/sql` store (`FOR UPDATE SKIP LOCKED`, `INSERT IGNORE`, prefix option, `Migrate`) |
| `migrations` | Embedded PostgreSQL and MySQL DDL (`//go:embed`) |
| `laravel` | Planned thin adapter sub-module for `go.laravel.com` |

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

For MySQL 8+, swap in `mysql.New(sqlDB, mysql.WithTablePrefix("logistics"))`.

### HTTP Idempotency Middleware

```go
handler := core.HTTPMiddleware(core.IdempotencyConfig{
    Store:        pgStore.Idempotency(),
    HeaderName:   "Idempotency-Key",
    TTL:          24 * time.Hour,
    LockDuration: 30 * time.Second,
})(myHandler)
```

## Roadmap

- **v0.1.0 (Current Scaffold)**: Core Outbox, Relayer (leases, exponential backoff, DLQ), Inbox deduplication, HTTP Idempotency middleware, `store/postgres` & `store/mysql` (`database/sql`), embedded migrations, CI.
- **v0.2.0**: Integration tests via `testcontainers-go`, `laravel/` sub-module adapter (`laravel.Package` + `outbox:relay` CLI).
- **v0.3.0**: Broker sub-module drivers (`drivers/nats`, `drivers/kafka`, `drivers/rabbitmq`), OpenTelemetry trace propagation, Prometheus metrics.

## License

MIT — see [LICENSE](LICENSE).
