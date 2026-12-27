# AGENTS.md — Integrating `github.com/vesforge/outbox`

## Module Layout

- `github.com/vesforge/outbox/core` — pure Go Outbox, Relayer, Inbox, `DBTX`/`WithTx` transaction context helpers, and `net/http` Idempotency middleware (stdlib only).
- `github.com/vesforge/outbox/store/postgres` — PostgreSQL `database/sql` implementation (`FOR UPDATE SKIP LOCKED`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, `Migrate`).
- `github.com/vesforge/outbox/store/mysql` — MySQL 8+ `database/sql` implementation (`FOR UPDATE SKIP LOCKED`, `INSERT IGNORE`, `WithTablePrefix`, `WithTxExtractor`, `Migrate`).
- `github.com/vesforge/outbox/migrations` — embedded SQL migrations (`PostgresFS`, `MySQLFS`).
- `laravel/` — planned sub-module for `go.laravel.com` (`github.com/vesforge/outbox/laravel`).

## Integration Rules

1. **Always pass the transaction context** (via `core.WithTx(ctx, tx)` or a custom `WithTxExtractor`) to `Outbox.Publish(txCtx, msg)` and `Inbox.Process(txCtx, ...)` so rows commit or roll back atomically with business state.
2. **Always set `AggregateKey`** for domain entities that require ordering (e.g., `shipment_id`, `order_id`).
3. **Never cache `5xx` responses** in idempotency stores — `core.HTTPMiddleware` automatically releases the lock on status `>= 500` or panics.
4. **Scope idempotency keys** via `IdempotencyConfig.ScopeFunc` (include tenant/user ID alongside method and path for multi-tenant APIs).
5. **Run migrations** from `migrations.PostgresFS` or `migrations.MySQLFS` before starting `Relayer.Run(ctx)`.

## Verification Commands

```bash
go vet ./...
go test -race -v ./...
```
