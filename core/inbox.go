package core

import (
	"context"
	"time"
)

const defaultInboxTTL = 7 * 24 * time.Hour

// InboxOption configures an Inbox consumer helper.
type InboxOption func(*Inbox)

// WithInboxClock sets the clock used for processed and expiry timestamps.
func WithInboxClock(c Clock) InboxOption {
	return func(i *Inbox) {
		if c != nil {
			i.clock = c
		}
	}
}

// WithInboxTTL sets how long deduplication records are retained.
func WithInboxTTL(ttl time.Duration) InboxOption {
	return func(i *Inbox) {
		if ttl > 0 {
			i.ttl = ttl
		}
	}
}

// Inbox guarantees at-most-once execution per (consumerGroup, messageID) pair.
type Inbox struct {
	store InboxStore
	clock Clock
	ttl   time.Duration
}

// NewInbox constructs an Inbox deduplicator.
func NewInbox(store InboxStore, opts ...InboxOption) (*Inbox, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	i := &Inbox{
		store: store,
		clock: RealClock{},
		ttl:   defaultInboxTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(i)
		}
	}
	return i, nil
}

// Process records (consumerGroup, messageID) and runs fn only if not previously recorded.
//
// WARNING: the dedup record is written before fn runs. If fn can fail and the
// message must be retried, Process MUST run inside a database transaction (the
// same one fn uses) so a failing fn rolls the dedup record back; otherwise the
// retry is skipped as a duplicate and the message is lost.
// It returns executed=true when fn ran, or executed=false when the message was skipped as a duplicate.
func (i *Inbox) Process(ctx context.Context, consumerGroup, messageID, topic string, fn func(context.Context) error) (bool, error) {
	if consumerGroup == "" {
		return false, ErrEmptyConsumerGroup
	}
	if messageID == "" {
		return false, ErrEmptyMessageID
	}

	now := i.clock.Now()
	inserted, err := i.store.RecordIfAbsent(ctx, consumerGroup, messageID, topic, now, now.Add(i.ttl))
	if err != nil {
		return false, err
	}
	if !inserted {
		return false, nil
	}

	if fn == nil {
		return true, nil
	}
	if err := fn(ctx); err != nil {
		return true, err
	}
	return true, nil
}
