package nats

import (
	"context"
	"errors"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/vesforge/outbox/core"
)

type fakeJetStream struct {
	lastMsg  *natsgo.Msg
	lastOpts []jetstream.PublishOpt
	err      error
}

func (f *fakeJetStream) PublishMsg(_ context.Context, msg *natsgo.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.lastMsg = msg
	f.lastOpts = opts
	if f.err != nil {
		return nil, f.err
	}
	return &jetstream.PubAck{Stream: "events", Sequence: 1}, nil
}

func TestNewValidation(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilJetStream) {
		t.Fatalf("expected ErrNilJetStream, got %v", err)
	}
}

func TestPublishDefaultAndPrefix(t *testing.T) {
	js := &fakeJetStream{}
	pub, err := New(js, WithSubjectPrefix("logistics."))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	rec := core.Record{
		ID:           "msg-123",
		Topic:        "shipment.created",
		AggregateKey: "shp-999",
		Payload:      []byte(`{"id":"shp-999"}`),
		Headers:      map[string]string{"traceparent": "00-abc-123-01"},
	}
	if err := pub.Publish(context.Background(), rec); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	msg := js.lastMsg
	if msg == nil {
		t.Fatal("expected message to be published")
	}
	if msg.Subject != "logistics.shipment.created" {
		t.Fatalf("unexpected subject: %s", msg.Subject)
	}
	if string(msg.Data) != `{"id":"shp-999"}` {
		t.Fatalf("unexpected payload: %s", string(msg.Data))
	}
	if msg.Header.Get(natsgo.MsgIdHdr) != "msg-123" {
		t.Fatalf("expected Nats-Msg-Id=msg-123, got %q", msg.Header.Get(natsgo.MsgIdHdr))
	}
	if msg.Header.Get("traceparent") != "00-abc-123-01" {
		t.Fatalf("expected traceparent header, got %q", msg.Header.Get("traceparent"))
	}
	if msg.Header.Get(HeaderOutboxTopic) != "shipment.created" {
		t.Fatalf("expected %s header, got %q", HeaderOutboxTopic, msg.Header.Get(HeaderOutboxTopic))
	}
	if msg.Header.Get(HeaderOutboxAggregateKey) != "shp-999" {
		t.Fatalf("expected %s header, got %q", HeaderOutboxAggregateKey, msg.Header.Get(HeaderOutboxAggregateKey))
	}
}

func TestPublishCustomSubjectFuncAndError(t *testing.T) {
	js := &fakeJetStream{}
	pub, err := New(js, WithSubjectFunc(func(rec core.Record) string {
		return "events." + rec.AggregateKey + "." + rec.Topic
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	rec := core.Record{
		ID:           "msg-456",
		Topic:        "order.paid",
		AggregateKey: "ord-42",
	}
	if err := pub.Publish(context.Background(), rec); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if js.lastMsg.Subject != "events.ord-42.order.paid" {
		t.Fatalf("unexpected custom subject: %s", js.lastMsg.Subject)
	}

	js.err = errors.New("stream not found")
	if err := pub.Publish(context.Background(), rec); err == nil {
		t.Fatal("expected publish error to propagate")
	}
}
