# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- `core`: Added fencing `LockToken` (`GenerateLockToken`) on `IdempotencyStore.Complete` and `Release` so stale workers cannot overwrite or clear reclaimed locks; added `DefaultPruneLimit = 1000` when prune limits are `<= 0`.
- `core`: Enforced SQL identifier length limits in `ValidateSQLIdentifier` (63 bytes) and `ValidateTablePrefix` (20 bytes); rejected typed-nil `DBTX` interfaces and `nil` contexts in `WithTx` and `TxFromContext`.
- `core`: Made UUIDv7-style ID generation strictly monotonic per instance with a mutex-guarded 12-bit sub-millisecond counter and negative-timestamp clamping.
- `core`: Hardened `Relayer` with panic recovery during `Publish`, lease preservation (skipping dead-lettering) on shutdown context cancellation/deadline expiration, symmetric backoff jitter (`WithJitter`), detached mark timeouts, and `slog` logging (`WithLogger`).
- `core`: Hardened `HTTPMiddleware` with bounded streaming overflow in `responseRecorder` (flushes headers/status/buffer and releases memory once `MaxResponseBodyBytes` is exceeded, skipping cache storage), query-string request hashing, hop-by-hop/`Date`/`Set-Cookie` header filtering, and `408`/`413`/`400` request body error mapping.
- `migrations`, `store/postgres`, `store/mysql`: Added `lock_token` column on `idempotency_keys` and `idx_outbox_messages_lease` index; quoted all interpolated SQL identifiers; added comment/string-literal-aware SQL statement splitting in `Migrate`.
- `drivers/nats`: Rejected empty `rec.ID` (`ErrEmptyMessageID`), forced `jetstream.WithMsgID(rec.ID)` last so `WithPublishOpts` cannot override deduplication, and preserved exact header key casing (e.g., `traceparent`).
- `laravel`: Scoped transaction extraction to the resolved connection pool with `safeResolveDB` and `ErrDatabaseUnavailable`; hardened `Idempotency` middleware to skip cookies, likely-streamed, and oversized responses with detached timeout cleanup; added early identifier validation in `Register` and hardened `outbox:relay` and `outbox:prune` CLI commands.

### Fixed
- `store/mysql`: Executed idempotency key `INSERT` in autocommit mode before `SELECT ... FOR UPDATE` on duplicate-key error 1062 and added bounded retry on InnoDB deadlock error 1213 to prevent deadlocks on concurrent acquires.

### Added
- `core`: Zero-dependency transactional `Outbox`, `Relayer` (leases, exponential backoff, DLQ), `Inbox` deduplication, `net/http` `HTTPMiddleware` for idempotency (`422` payload mismatch, `409` conflict with `Retry-After`, replay header `X-Idempotent-Replayed`, no `5xx` caching), `DBTX`/`WithTx` context helpers, and thread-safe `MemoryStore`.
- `migrations`: Embedded PostgreSQL and MySQL DDL (`PostgresFS`, `MySQLFS`).
- `store/postgres`: PostgreSQL `database/sql` store with `FOR UPDATE SKIP LOCKED`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, and `Migrate`.
- `store/mysql`: MySQL 8+ `database/sql` store with two-step `FOR UPDATE SKIP LOCKED` claiming, duplicate-key `INSERT` handling, `WithTablePrefix`, `WithTxExtractor`, and statement-split `Migrate`.
- `laravel`: Independent `github.com/vesforge/outbox/laravel` sub-module targeting `go.laravel.com v0.7.0` with `laravel.Package` registration, embedded `db.Migration`, `db.From(ctx)` transaction bridge, struct-based `Idempotency` middleware, and `outbox:relay` / `outbox:prune` CLI commands.
- `drivers/nats`: Independent `github.com/vesforge/outbox/drivers/nats` sub-module implementing `core.Publisher` for NATS JetStream with `Nats-Msg-Id` deduplication, subject prefix/routing, and header propagation.
- `integration`: Real PostgreSQL 16 (`pgx/v5`) and MySQL 8.4 (`go-sql-driver/mysql`) integration test suite verifying transaction rollback/commit, 5-worker `FOR UPDATE SKIP LOCKED` concurrency, DLQ/pruning, concurrent `Inbox` deduplication, and 20-goroutine `Idempotency` race handling.
- Repository hygiene and CI gates: `.gitattributes`, `.editorconfig`, `.golangci.yml`, `CONTRIBUTING.md`, `SECURITY.md`, `golangci-lint`, `govulncheck`, weekly `go.laravel.com@latest` compatibility workflow, Postgres/MySQL service containers in CI, and Dependabot configuration.
