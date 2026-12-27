module github.com/vesforge/outbox/drivers/nats

go 1.23

require (
	github.com/nats-io/nats.go v1.39.1
	github.com/vesforge/outbox v0.0.0
)

require (
	github.com/klauspost/compress v1.17.9 // indirect
	github.com/nats-io/nkeys v0.4.9 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.31.0 // indirect
	golang.org/x/sys v0.28.0 // indirect
	golang.org/x/text v0.21.0 // indirect
)

replace github.com/vesforge/outbox => ../../
