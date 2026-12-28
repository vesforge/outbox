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
		Headers: map[string]string{
			"traceparent": "00-abc-123-01",
			"tracestate":  "vendor=1",
			"nats-msg-id": "spoofed-id",
		},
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
	if _, exists := msg.Header["nats-msg-id"]; exists {
		t.Fatalf("expected lowercase spoofed nats-msg-id header to be stripped, got %+v", msg.Header)
	}
	// Verify exact header key casing is preserved.
	if vals, ok := msg.Header["traceparent"]; !ok || len(vals) != 1 || vals[0] != "00-abc-123-01" {
		t.Fatalf("expected exact-case traceparent header, got %+v", msg.Header)
	}
	if vals, ok := msg.Header["tracestate"]; !ok || len(vals) != 1 || vals[0] != "vendor=1" {
		t.Fatalf("expected exact-case tracestate header, got %+v", msg.Header)
	}
	if _, canonicalized := msg.Header["Traceparent"]; canonicalized {
		t.Fatalf("expected header key NOT to be canonicalized to Traceparent, got %+v", msg.Header)
	}
	if msg.Header.Get(HeaderOutboxTopic) != "shipment.created" {
		t.Fatalf("expected %s header, got %q", HeaderOutboxTopic, msg.Header.Get(HeaderOutboxTopic))
	}
	if msg.Header.Get(HeaderOutboxAggregateKey) != "shp-999" {
		t.Fatalf("expected %s header, got %q", HeaderOutboxAggregateKey, msg.Header.Get(HeaderOutboxAggregateKey))
	}
}

func TestPublishEmptyIDRejected(t *testing.T) {
	js := &fakeJetStream{}
	pub, err := New(js)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := pub.Publish(context.Background(), core.Record{Topic: "t", ID: ""}); !errors.Is(err, ErrEmptyMessageID) {
		t.Fatalf("expected ErrEmptyMessageID, got %v", err)
	}
	if err := pub.Publish(context.Background(), core.Record{Topic: "t", ID: "   "}); !errors.Is(err, ErrEmptyMessageID) {
		t.Fatalf("expected ErrEmptyMessageID for whitespace ID, got %v", err)
	}
}

func TestPublishOptsCannotOverrideMsgID(t *testing.T) {
	js := &fakeJetStream{}
	pub, err := New(js, WithPublishOpts(jetstream.WithMsgID("override-attempt")))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	rec := core.Record{ID: "real-id", Topic: "order.created"}
	if err := pub.Publish(context.Background(), rec); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(js.lastOpts) != 2 {
		t.Fatalf("expected 2 publish opts (caller opt + enforced WithMsgID), got %d", len(js.lastOpts))
	}
	if js.lastMsg.Header.Get(natsgo.MsgIdHdr) != "real-id" {
		t.Fatalf("expected Nats-Msg-Id=real-id, got %q", js.lastMsg.Header.Get(natsgo.MsgIdHdr))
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

func TestPublishValidatesSubjectAndSanitizesHeaders(t *testing.T) {
	js := &fakeJetStream{}
	pub, err := New(js)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for _, badTopic := range []string{"", "a b", "a.*.b", "a.>", ".a", "a.", "a..b", "a\r\nb"} {
		err := pub.Publish(context.Background(), core.Record{ID: "id-1", Topic: badTopic})
		if !errors.Is(err, ErrInvalidSubject) {
			t.Fatalf("topic %q: expected ErrInvalidSubject, got %v", badTopic, err)
		}
	}

	rec := core.Record{
		ID:    "id-safe",
		Topic: "order.created",
		Headers: map[string]string{
			"traceparent":            "00-ok",
			"Bad\r\nKey":             "injected",
			"Bad:Key":                "injected",
			HeaderOutboxAggregateKey: "spoofed-agg",
			"Nats-Rollup":            "all",
			"nats-msg-ttl":           "10s",
		},
	}
	if err := pub.Publish(context.Background(), rec); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	h := js.lastMsg.Header
	if h.Get("traceparent") != "00-ok" {
		t.Fatalf("expected traceparent preserved, got %+v", h)
	}
	for _, forbidden := range []string{"Bad\r\nKey", "Bad:Key", HeaderOutboxAggregateKey, "Nats-Rollup", "nats-msg-ttl"} {
		if _, exists := h[forbidden]; exists {
			t.Fatalf("expected header %q to be stripped, got %+v", forbidden, h)
		}
	}

	// Nil PublishOpt is ignored and non-ASCII header key is rejected.
	pub2, err := New(js, WithPublishOpts(nil))
	if err != nil {
		t.Fatalf("New with nil opt: %v", err)
	}
	if err := pub2.Publish(context.Background(), core.Record{
		ID:      "id-nonascii",
		Topic:   "order.created",
		Headers: map[string]string{"bad\x80key": "v", "good": "ok"},
	}); err != nil {
		t.Fatalf("Publish with nil opt: %v", err)
	}
	if _, exists := js.lastMsg.Header["bad\x80key"]; exists {
		t.Fatalf("expected non-ASCII header key to be stripped")
	}
	if js.lastMsg.Header.Get("good") != "ok" {
		t.Fatalf("expected good header preserved")
	}

	// Header value containing CRLF injection must be stripped.
	if err := pub2.Publish(context.Background(), core.Record{
		ID:      "id-crlf-val",
		Topic:   "order.created",
		Headers: map[string]string{"X-Evil": "ok\r\nNats-Rollup: all", "X-Safe": "clean"},
	}); err != nil {
		t.Fatalf("Publish CRLF header value: %v", err)
	}
	if _, exists := js.lastMsg.Header["X-Evil"]; exists {
		t.Fatalf("expected CRLF header value stripped, got %+v", js.lastMsg.Header)
	}
	if js.lastMsg.Header.Get("X-Safe") != "clean" {
		t.Fatalf("expected X-Safe preserved")
	}

	// CRLF/NUL in ID, Topic, or AggregateKey must return an error.
	for _, bad := range []core.Record{
		{ID: "id\r\nNats-Rollup: all", Topic: "order.created"},
		{ID: "id-1", Topic: "order.created\n"},
		{ID: "id-2", Topic: "order.created", AggregateKey: "agg\x00key"},
	} {
		if err := pub2.Publish(context.Background(), bad); err == nil {
			t.Fatalf("expected error for invalid header metadata in %+v", bad)
		}
	}
}
