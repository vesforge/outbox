# `github.com/vesforge/outbox/laravel` (Planned Sub-Module)

This directory will be published as an independent Go sub-module (`laravel/go.mod`, tagged `laravel/v0.x.y`) so the root `github.com/vesforge/outbox` module stays dependency-free for plain Go services.

## Planned Responsibilities

1. **Package Registration**: Implement `laravel.Package` with `Register(app *laravel.Registrar)` to register embedded SQL migrations, config defaults, and CLI commands (`outbox:relay`, `outbox:prune`).
2. **Transaction Context Bridge**: Extract active transactions from `go.laravel.com/db` (`db.Transaction`) via `context.Context` so `outbox.Publish(txCtx, ...)` commits atomically with business writes.
3. **Middleware Adapter**: Wrap `core.HTTPMiddleware` into a Laravel Go middleware matching `*web.Request` / `web.Next` / `*web.Response`.
4. **Laravel Queue Publisher**: Optional `Publisher` forwarding outbox records to Laravel Go queues.

## Compatibility Target

Kept isolated here so breaking changes in `go.laravel.com` `v0.x` only require releasing a new `laravel/v*` tag.
