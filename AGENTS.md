# AGENTS.md — Integrating `github.com/vesforge/outbox`

## Module Layout

- `github.com/vesforge/outbox/core` — pure Go Outbox, Relayer, Inbox, `DBTX`/`WithTx` transaction context helpers, and `net/http` Idempotency middleware (stdlib only).
- `github.com/vesforge/outbox/store/postgres` — PostgreSQL `database/sql` implementation (`FOR UPDATE SKIP LOCKED`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, `Migrate`).
- `github.com/vesforge/outbox/store/mysql` — MySQL 8.0+ / MariaDB 10.6+ `database/sql` implementation (`FOR UPDATE SKIP LOCKED`, duplicate-key `INSERT`, `WithTablePrefix`, `WithTxExtractor`, `Migrate`; requires `?parseTime=true&loc=UTC`).
- `github.com/vesforge/outbox/migrations` — embedded SQL migrations (`PostgresFS`, `MySQLFS`).
- `github.com/vesforge/outbox/laravel` — thin adapter sub-module for `go.laravel.com v0.7.0` (`package outbox`).
- `github.com/vesforge/outbox/drivers/nats` — NATS JetStream `core.Publisher` sub-module (`Nats-Msg-Id` deduplication).
- `github.com/vesforge/outbox/integration` — real PostgreSQL & MySQL integration test suite (`POSTGRES_DSN`, `MYSQL_DSN`).

## Integration Rules

1. **Always pass the transaction context** (via `core.WithTx(ctx, tx)` or a custom `WithTxExtractor`) to `Outbox.Publish(txCtx, msg)` and `Inbox.Process(txCtx, ...)` so rows commit or roll back atomically with business state.
2. **Set `AggregateKey`** as partition/routing metadata for domain entities (e.g., `shipment_id`, `order_id`). Note that `AggregateKey` is propagated to brokers (for example `X-Outbox-Aggregate-Key`) and is **not** a strict head-of-line lock in `core.Relayer`.
3. **Never cache `5xx` responses** in idempotency stores — `core.HTTPMiddleware` automatically releases the lock on status `>= 500` or panics.
4. **Scope idempotency keys** via `IdempotencyConfig.ScopeFunc` (include tenant/user ID alongside method and path for multi-tenant APIs).
5. **Run migrations** from `migrations.PostgresFS` or `migrations.MySQLFS` before starting `Relayer.Run(ctx)`.

## Verification Commands

```bash
go vet ./...
go test -race -v ./...
```
