// Package nats provides a NATS JetStream core.Publisher implementation.
package nats

import (
	"context"
	"errors"
	"fmt"
	"net/textproto"
	"strings"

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

var (
	// ErrNilJetStream is returned when New receives a nil JetStreamPublisher.
	ErrNilJetStream = errors.New("nats: jetstream publisher is required")
	// ErrEmptyMessageID is returned when Publish receives a record with an empty ID.
	ErrEmptyMessageID = errors.New("nats: message id is required")
	// ErrInvalidSubject is returned when the derived NATS subject is malformed or contains wildcards.
	ErrInvalidSubject = errors.New("nats: invalid subject")
)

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
// Note: jetstream.WithMsgID is always forced to rec.ID so deduplication cannot be overridden.
func WithPublishOpts(opts ...jetstream.PublishOpt) Option {
	return func(p *Publisher) {
		for _, opt := range opts {
			if opt != nil {
				p.pubOpts = append(p.pubOpts, opt)
			}
		}
	}
}

var _ core.Publisher = (*Publisher)(nil)

// Publisher delivers outbox records to NATS JetStream with Nats-Msg-Id
// deduplication and exact-case header propagation.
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
	if strings.TrimSpace(rec.ID) == "" {
		return ErrEmptyMessageID
	}

	subject := p.subjectPrefix + rec.Topic
	if p.subjectFunc != nil {
		subject = p.subjectFunc(rec)
	}
	if err := validateSubject(subject); err != nil {
		return err
	}
	if !isValidHeaderValue(rec.ID) {
		return fmt.Errorf("nats: invalid header value for message id")
	}
	if !isValidHeaderValue(rec.Topic) {
		return fmt.Errorf("nats: invalid header value for topic")
	}
	if !isValidHeaderValue(rec.AggregateKey) {
		return fmt.Errorf("nats: invalid header value for aggregate key")
	}

	canonMsgID := textproto.CanonicalMIMEHeaderKey(natsgo.MsgIdHdr)
	canonTopic := textproto.CanonicalMIMEHeaderKey(HeaderOutboxTopic)
	canonAgg := textproto.CanonicalMIMEHeaderKey(HeaderOutboxAggregateKey)

	headers := make(natsgo.Header, len(rec.Headers)+3)
	for k, v := range rec.Headers {
		if !isValidHeaderKey(k) || !isValidHeaderValue(v) {
			continue
		}
		ck := textproto.CanonicalMIMEHeaderKey(k)
		if ck == canonMsgID || ck == canonTopic || ck == canonAgg || strings.HasPrefix(strings.ToLower(k), "nats-") {
			continue
		}
		// Preserve exact header key casing (e.g., traceparent stays traceparent).
		headers[k] = []string{v}
	}
	headers[natsgo.MsgIdHdr] = []string{rec.ID}
	headers[HeaderOutboxTopic] = []string{rec.Topic}
	if rec.AggregateKey != "" {
		headers[HeaderOutboxAggregateKey] = []string{rec.AggregateKey}
	}

	msg := &natsgo.Msg{
		Subject: subject,
		Header:  headers,
		Data:    rec.Payload,
	}

	// Append WithMsgID(rec.ID) last so WithPublishOpts cannot override deduplication.
	opts := make([]jetstream.PublishOpt, 0, len(p.pubOpts)+1)
	opts = append(opts, p.pubOpts...)
	opts = append(opts, jetstream.WithMsgID(rec.ID))

	if _, err := p.js.PublishMsg(ctx, msg, opts...); err != nil {
		return fmt.Errorf("nats: publish subject %q id %q: %w", subject, rec.ID, err)
	}
	return nil
}

func validateSubject(subject string) error {
	if subject == "" {
		return fmt.Errorf("%w: empty", ErrInvalidSubject)
	}
	if strings.HasPrefix(subject, ".") || strings.HasSuffix(subject, ".") || strings.Contains(subject, "..") {
		return fmt.Errorf("%w: empty token in %q", ErrInvalidSubject, subject)
	}
	for i := 0; i < len(subject); i++ {
		ch := subject[i]
		if ch <= ' ' || ch == 0x7f || ch == '*' || ch == '>' {
			return fmt.Errorf("%w: disallowed character in %q", ErrInvalidSubject, subject)
		}
	}
	return nil
}

func isValidHeaderKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		ch := key[i]
		if ch <= ' ' || ch >= 0x7f || ch == ':' {
			return false
		}
	}
	return true
}

func isValidHeaderValue(val string) bool {
	for i := 0; i < len(val); i++ {
		ch := val[i]
		if ch == '\r' || ch == '\n' || ch == 0 {
			return false
		}
	}
	return true
}
