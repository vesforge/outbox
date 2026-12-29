# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `core`, `store/postgres`, `store/mysql`: Optional `OutboxDeadLetterStore` with `RequeueDead` (reset attempts, back to pending) and `PruneDead` (delete dead records created before a cutoff).
- `migrations/postgres`: `0002_narrow_poll_index.sql` narrows `idx_outbox_messages_poll` to `status = 'pending'`; `Migrate` now records applied files in a `schema_migrations` ledger table so each runs once.

### Changed
- `core`, `laravel`: Idempotency request hashes now length-prefix (uint64 big-endian) the method, path, query, and body so a NUL byte in a decoded path can no longer collide with a different request; stored request hashes from earlier pre-release builds will not match. `Idempotency-Key` handling now uses all header values (multiple values or an explicitly empty value return `400`), `ScopeFunc` security guidance was documented, and request bodies larger than `MaxBodyBytes` are rejected early from `Content-Length`.
- `core`: Added `WithPublishTimeout`; publish contexts are bounded by the record lease; `Relayer.Run` only skips the poll wait after an error-free full batch; publisher panics include a short stack; `WithBackoff` raises the maximum when it is below the base.
- `store/postgres`, `store/mysql`: `ClaimBatch` bounds its `NOT IN` / `IN` lists (500 ids per chunk); `findPGSQLState` prefers `SQLState()` over reflective `Code` fields.
- `laravel`: `Idempotency` reuses the dialect store per connection pool instead of building one per request; an empty 200/201/202 response is cached when it sets `Content-Length: 0`.
- `store/mysql`: Idempotency acquire runs in `READ COMMITTED`. `store/postgres`: scanned timestamps are normalized to UTC.
- `core`: Added fencing `LockToken` (`GenerateLockToken`) on `IdempotencyStore.Complete` and `Release` so stale workers cannot overwrite or clear reclaimed locks; added `DefaultPruneLimit = 1000` when prune limits are `<= 0`.
- `core`: Enforced SQL identifier length limits in `ValidateSQLIdentifier` (63 bytes) and `ValidateTablePrefix` (20 bytes); rejected typed-nil `DBTX` interfaces and `nil` contexts in `WithTx` and `TxFromContext`.
- `core`: Made UUIDv7-style ID generation strictly monotonic per instance with a mutex-guarded 12-bit sub-millisecond counter and negative-timestamp clamping.
- `core`: Hardened `Relayer` with panic recovery during `Publish`, lease preservation (skipping dead-lettering) on shutdown context cancellation/deadline expiration, symmetric backoff jitter (`WithJitter`), detached mark timeouts, and `slog` logging (`WithLogger`).
- `core`: Hardened `HTTPMiddleware` with bounded streaming overflow in `responseRecorder` (flushes headers/status/buffer and releases memory once `MaxResponseBodyBytes` is exceeded, skipping cache storage), query-string request hashing, hop-by-hop/`Date`/`Set-Cookie` header filtering, and `408`/`413`/`400` request body error mapping.
- `migrations`, `store/postgres`, `store/mysql`: Added `lock_token` column on `idempotency_keys` and `idx_outbox_messages_lease` index; quoted all interpolated SQL identifiers; added comment/string-literal-aware SQL statement splitting in `Migrate`.
- `drivers/nats`: Rejected empty `rec.ID` (`ErrEmptyMessageID`), forced `jetstream.WithMsgID(rec.ID)` last so `WithPublishOpts` cannot override deduplication, and preserved exact header key casing (e.g., `traceparent`).
- `laravel`: Scoped transaction extraction to the resolved connection pool with `safeResolveDB` and `ErrDatabaseUnavailable`; hardened `Idempotency` middleware to skip cookies, likely-streamed, and oversized responses with detached timeout cleanup; added early identifier validation in `Register` and hardened `outbox:relay` and `outbox:prune` CLI commands.

### Fixed
- `store/mysql`: Replaced `RowsAffected()`-based inbox deduplication with atomic single-statement `INSERT ... ON DUPLICATE KEY UPDATE` using `LAST_INSERT_ID(1)` / `LAST_INSERT_ID(2)` so deduplication stays exact under both `clientFoundRows=false` and `clientFoundRows=true` without S->X lock-upgrade deadlocks or prune races.
- `store/mysql`: Executed idempotency key `INSERT` in autocommit mode before `SELECT ... FOR UPDATE` on duplicate-key error 1062 and added bounded retry on InnoDB deadlock error 1213; switched `PruneOutbox`, `PruneInbox`, and `PruneIdempotency` to `READ COMMITTED` + `FOR UPDATE SKIP LOCKED` with deadlock retries.
- `store/postgres`: Bound JSON headers as `string` in both `OutboxStore.Insert` and `IdempotencyStore.Complete` (`::jsonb` compatibility with `lib/pq` and simple protocol); added `FOR UPDATE SKIP LOCKED` and repeated predicates to `Prune*` CTEs; expanded `isUniqueViolation` for multi-errors and `lib/pq`.
- `core`, `drivers/nats`: Added `OutboxReleaseStore` (`ReleasePending` fenced by `expectedLockedUntil` while preserving `available_at`), empty `workerID` checks in `ClaimBatch`, pointer cloning in `MemoryStore.ClaimBatch`, UTF-8-safe `last_error` truncation (60,000 bytes), `responseRecorder` `Flush`/`Hijack`, `Set-Cookie` lock release, canonical `Vary`/`Set-Cookie` append in `copyHeaders`, invalid UTF-8/CTL rejection on `Idempotency-Key`, scope SHA-256 hashing (`>255` bytes / NUL / invalid UTF-8), NATS subject validation (`ErrInvalidSubject`), header sanitization (`Nats-*`, non-ASCII, CRLF, `:`), and nil `WithPublishOpts` filtering.
- `migrations`, `laravel`, CI: Switched MySQL tables to `COLLATE=utf8mb4_bin`; added `Jitter`, `ErrorHandler`, and `Logger` to `laravel.Config`; migrated `.golangci.yml` to v2, upgraded CI to `golangci-lint-action@v7` (`v2.13.2`), added `-count=1` to `-race` steps, added `govulncheck` to `test-integration`, and hardened DB healthchecks.

### Added
- `core`: Zero-dependency transactional `Outbox`, `Relayer` (leases, exponential backoff, DLQ), `Inbox` deduplication, `net/http` `HTTPMiddleware` for idempotency (`422` payload mismatch, `409` conflict with `Retry-After`, replay header `X-Idempotent-Replayed`, no `5xx` caching), `DBTX`/`WithTx` context helpers, and thread-safe `MemoryStore`.
- `migrations`: Embedded PostgreSQL and MySQL DDL (`PostgresFS`, `MySQLFS`).
- `store/postgres`: PostgreSQL `database/sql` store with `FOR UPDATE SKIP LOCKED`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, and `Migrate`.
- `store/mysql`: MySQL 8+ `database/sql` store with two-step `FOR UPDATE SKIP LOCKED` claiming, duplicate-key `INSERT` handling, `WithTablePrefix`, `WithTxExtractor`, and statement-split `Migrate`.
- `laravel`: Independent `github.com/vesforge/outbox/laravel` sub-module targeting `go.laravel.com v0.7.0` with `laravel.Package` registration, embedded `db.Migration`, `db.From(ctx)` transaction bridge, struct-based `Idempotency` middleware, and `outbox:relay` / `outbox:prune` CLI commands.
- `drivers/nats`: Independent `github.com/vesforge/outbox/drivers/nats` sub-module implementing `core.Publisher` for NATS JetStream with `Nats-Msg-Id` deduplication, subject prefix/routing, and header propagation.
- `integration`: Real PostgreSQL 16 (`pgx/v5`) and MySQL 8.4 (`go-sql-driver/mysql`) integration test suite verifying transaction rollback/commit, 5-worker `FOR UPDATE SKIP LOCKED` concurrency, DLQ/pruning, concurrent `Inbox` deduplication, and 20-goroutine `Idempotency` race handling.
- Repository hygiene and CI gates: `.gitattributes`, `.editorconfig`, `.golangci.yml`, `CONTRIBUTING.md`, `SECURITY.md`, `golangci-lint`, `govulncheck`, weekly `go.laravel.com@latest` compatibility workflow, Postgres/MySQL service containers in CI, and Dependabot configuration.
