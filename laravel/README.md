# `github.com/vesforge/outbox/laravel`

Thin [Laravel Go](https://go.laravel.com) (`v0.7.0+`) adapter sub-module for `github.com/vesforge/outbox`. Lives in its own `go.mod` so plain Go services never pull `go.laravel.com` dependencies, and pre-1.0 framework updates only require releasing a new `laravel/v*` tag.

> **Compatibility:** Tested against `go.laravel.com v0.7.0` (Go `1.27`).

## Installation

```bash
go get github.com/vesforge/outbox/laravel
```

## Registration (`bootstrap/app.go`)

```go
package bootstrap

import (
	laravel "go.laravel.com"
	outbox "github.com/vesforge/outbox/laravel"
)

var Outbox = outbox.New(outbox.Config{
	Publisher:   myPublisher,
	Schema:      "",           // Optional PostgreSQL schema
	TablePrefix: "",           // Optional table prefix
	BatchSize:   50,
})

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			Outbox,
		},
	}
}
```

## Usage

### 1. Run Migrations & Relayer CLI

`Register` automatically adds the embedded schema migration (`2026_12_27_000001_create_vesforge_outbox_tables`) and two CLI commands:

```bash
go run . migrate
go run . outbox:relay
go run . outbox:prune
```

### 2. Transactional Outbox Publish

```go
err := db.Transaction(r, func(ctx context.Context) error {
	if err := createShipment(ctx, input); err != nil {
		return err
	}
	_, err := bootstrap.Outbox.Publish(ctx, core.Message{
		Topic:        "shipment.created",
		AggregateKey: input.ID,
		Payload:      payload,
	})
	return err
})
```

### 3. Transactional Inbox Deduplication

```go
var executed bool
err := db.Transaction(ctx, func(txCtx context.Context) error {
	var err error
	executed, err = bootstrap.Outbox.ProcessInbox(txCtx, "billing-service", msg.ID, msg.Topic, func(txCtx context.Context) error {
		return createInvoice(txCtx, msg.Payload)
	})
	return err
})
```

### 4. HTTP Idempotency Middleware

> **Security:** on authenticated routes `ScopeFunc` **MUST** include the tenant or
> user identity (e.g. `"user:42 POST /orders"`), and the middleware **MUST** run
> after authentication. The default scope (method + path) is shared by all callers,
> so without an identity component different users reusing the same
> `Idempotency-Key` and payload would receive each other's cached responses.

```go
route.Middleware(bootstrap.Outbox.Middleware()).
	Post("/api/v1/shipments", shipments.Store)
```

Or use the zero-value struct directly against your default database connection:

```go
route.Middleware(outbox.Idempotency{
	RequireKey: true,
	TTL:        24 * time.Hour,
}).Post("/api/v1/shipments", shipments.Store)
```
