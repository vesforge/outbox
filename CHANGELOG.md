# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `core`: Zero-dependency transactional `Outbox`, `Relayer` (leases, exponential backoff, DLQ), `Inbox` deduplication, `net/http` `HTTPMiddleware` for idempotency (`422` payload mismatch, `409` conflict with `Retry-After`, replay header `X-Idempotent-Replayed`, no `5xx` caching), `DBTX`/`WithTx` context helpers, and thread-safe `MemoryStore`.
- `migrations`: Embedded PostgreSQL and MySQL DDL (`PostgresFS`, `MySQLFS`).
- `store/postgres`: PostgreSQL `database/sql` store with `FOR UPDATE SKIP LOCKED`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, and `Migrate`.
- `store/mysql`: MySQL 8+ `database/sql` store with two-step `FOR UPDATE SKIP LOCKED` claiming, `INSERT IGNORE`, `WithTablePrefix`, `WithTxExtractor`, and statement-split `Migrate`.
- `laravel`: Independent `github.com/vesforge/outbox/laravel` sub-module targeting `go.laravel.com v0.7.0` with `laravel.Package` registration, embedded `db.Migration`, `db.From(ctx)` transaction bridge, struct-based `Idempotency` middleware, and `outbox:relay` / `outbox:prune` CLI commands.
- `drivers/nats`: Independent `github.com/vesforge/outbox/drivers/nats` sub-module implementing `core.Publisher` for NATS JetStream with `Nats-Msg-Id` deduplication, subject prefix/routing, and header propagation.
- `integration`: Real PostgreSQL 16 (`pgx/v5`) and MySQL 8.4 (`go-sql-driver/mysql`) integration test suite verifying transaction rollback/commit, 5-worker `FOR UPDATE SKIP LOCKED` concurrency, DLQ/pruning, concurrent `Inbox` deduplication, and 20-goroutine `Idempotency` race handling.
- Repository hygiene and CI gates: `.gitattributes`, `.editorconfig`, `.golangci.yml`, `CONTRIBUTING.md`, `SECURITY.md`, `golangci-lint`, `govulncheck`, weekly `go.laravel.com@latest` compatibility workflow, Postgres/MySQL service containers in CI, and Dependabot configuration.
