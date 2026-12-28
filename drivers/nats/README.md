# `github.com/vesforge/outbox/drivers/nats`

NATS JetStream `core.Publisher` driver for `github.com/vesforge/outbox`. Lives in its own `go.mod` so consumers only download `github.com/nats-io/nats.go` when they use NATS.

## Installation

```bash
go get github.com/vesforge/outbox/drivers/nats
```

## Usage

```go
import (
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	natsdriver "github.com/vesforge/outbox/drivers/nats"
	"github.com/vesforge/outbox/core"
)

nc, err := nats.Connect(nats.DefaultURL)
js, err := jetstream.New(nc)

pub, err := natsdriver.New(js, natsdriver.WithSubjectPrefix("logistics."))
relayer, err := core.NewRelayer(pgStore.Outbox(), pub, core.WithBatchSize(50))
```

Every published message sets:
- `Nats-Msg-Id` to the outbox record `ID` for JetStream server-side deduplication.
- `X-Outbox-Topic` to `rec.Topic`.
- `X-Outbox-Aggregate-Key` to `rec.AggregateKey` (when non-empty).
- Valid entries from `rec.Headers` with exact casing preserved (such as OpenTelemetry `traceparent`). Reserved `Nats-*`, `X-Outbox-Topic`, `X-Outbox-Aggregate-Key`, and invalid header keys (whitespace, `:`, non-ASCII, or control characters) are stripped; subjects are validated against wildcards, empty tokens, whitespace, and control characters (`ErrInvalidSubject`).
