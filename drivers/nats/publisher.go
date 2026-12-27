package nats

import (
	"context"
	"errors"
	"fmt"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/vesforge/outbox/core"
)

const (
	// HeaderOutboxTopic carries the original outbox message topic.
	HeaderOutboxTopic = "X-Outbox-Topic"
	// HeaderOutboxAggregateKey carries the entity ordering key when present.
	HeaderOutboxAggregateKey = "X-Outbox-Aggregate-Key"
)

// ErrNilJetStream is returned when New receives a nil JetStreamPublisher.
var ErrNilJetStream = errors.New("nats: jetstream publisher is required")

// JetStreamPublisher abstracts jetstream.JetStream's PublishMsg method.
type JetStreamPublisher interface {
	PublishMsg(ctx context.Context, msg *natsgo.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// Option configures a NATS JetStream Publisher.
type Option func(*Publisher)

// WithSubjectPrefix prepends prefix to rec.Topic when building the NATS subject.
func WithSubjectPrefix(prefix string) Option {
	return func(p *Publisher) {
		p.subjectPrefix = prefix
	}
}

// WithSubjectFunc overrides subject derivation for each outbox record.
func WithSubjectFunc(fn func(core.Record) string) Option {
	return func(p *Publisher) {
		if fn != nil {
			p.subjectFunc = fn
		}
	}
}

// WithPublishOpts supplies default jetstream.PublishOpt values on every publish.
func WithPublishOpts(opts ...jetstream.PublishOpt) Option {
	return func(p *Publisher) {
		p.pubOpts = append(p.pubOpts, opts...)
	}
}

var _ core.Publisher = (*Publisher)(nil)

// Publisher delivers outbox records to NATS JetStream with Nats-Msg-Id
// deduplication and full header propagation.
type Publisher struct {
	js            JetStreamPublisher
	subjectPrefix string
	subjectFunc   func(core.Record) string
	pubOpts       []jetstream.PublishOpt
}

// New constructs a NATS JetStream core.Publisher.
func New(js JetStreamPublisher, opts ...Option) (*Publisher, error) {
	if js == nil {
		return nil, ErrNilJetStream
	}
	p := &Publisher{js: js}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p, nil
}

// Publish sends rec to NATS JetStream, setting Nats-Msg-Id to rec.ID so retries
// are deduplicated server-side by JetStream within its duplicate window.
func (p *Publisher) Publish(ctx context.Context, rec core.Record) error {
	subject := p.subjectPrefix + rec.Topic
	if p.subjectFunc != nil {
		subject = p.subjectFunc(rec)
	}

	headers := make(natsgo.Header, len(rec.Headers)+3)
	for k, v := range rec.Headers {
		headers.Set(k, v)
	}
	headers.Set(natsgo.MsgIdHdr, rec.ID)
	headers.Set(HeaderOutboxTopic, rec.Topic)
	if rec.AggregateKey != "" {
		headers.Set(HeaderOutboxAggregateKey, rec.AggregateKey)
	}

	msg := &natsgo.Msg{
		Subject: subject,
		Header:  headers,
		Data:    rec.Payload,
	}

	if _, err := p.js.PublishMsg(ctx, msg, p.pubOpts...); err != nil {
		return fmt.Errorf("nats: publish subject %q id %q: %w", subject, rec.ID, err)
	}
	return nil
}
