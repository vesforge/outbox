package core

import (
	"context"
	"net/http"
	"sort"
	"sync"
	"time"
)

type inboxKey struct {
	consumerGroup string
	messageID     string
}

type inboxRecord struct {
	topic       string
	processedAt time.Time
	expiresAt   time.Time
}

type idemKey struct {
	scope string
	key   string
}

// MemoryStore is a concurrency-safe in-memory implementation of OutboxStore,
// InboxStore, and IdempotencyStore intended for unit tests and local development.
type MemoryStore struct {
	mu      sync.Mutex
	outbox  map[string]Record
	inbox   map[inboxKey]inboxRecord
	idemp   map[idemKey]IdempotencyEntry
	order   []string
}

// NewMemoryStore initializes a new MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		outbox: make(map[string]Record),
		inbox:  make(map[inboxKey]inboxRecord),
		idemp:  make(map[idemKey]IdempotencyEntry),
	}
}

// Insert stores a new outbox record.
func (s *MemoryStore) Insert(_ context.Context, rec Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec.Payload = cloneBytes(rec.Payload)
	rec.Headers = cloneHeaders(rec.Headers)
	if _, exists := s.outbox[rec.ID]; !exists {
		s.order = append(s.order, rec.ID)
	}
	s.outbox[rec.ID] = rec
	return nil
}

// ClaimBatch leases up to limit ready records (pending or expired processing leases).
func (s *MemoryStore) ClaimBatch(_ context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		return nil, nil
	}

	claimed := make([]Record, 0, min(limit, len(s.order)))
	// Sort by (AvailableAt, ID) for deterministic polling order.
	candidates := make([]Record, 0, len(s.outbox))
	for _, id := range s.order {
		rec := s.outbox[id]
		isPendingReady := rec.Status == StatusPending && !rec.AvailableAt.After(now)
		isLeaseExpired := rec.Status == StatusProcessing && rec.LockedUntil != nil && !rec.LockedUntil.After(now)
		if isPendingReady || isLeaseExpired {
			candidates = append(candidates, rec)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].AvailableAt.Equal(candidates[j].AvailableAt) {
			return candidates[i].AvailableAt.Before(candidates[j].AvailableAt)
		}
		return candidates[i].ID < candidates[j].ID
	})

	leaseEnd := now.Add(leaseDuration)
	for _, rec := range candidates {
		if len(claimed) >= limit {
			break
		}
		rec.Status = StatusProcessing
		rec.Attempts++
		rec.LockedBy = workerID
		until := leaseEnd
		rec.LockedUntil = &until
		s.outbox[rec.ID] = rec

		out := rec
		out.Payload = cloneBytes(rec.Payload)
		out.Headers = cloneHeaders(rec.Headers)
		claimed = append(claimed, out)
	}
	return claimed, nil
}

// MarkPublished transitions a leased record to StatusPublished.
func (s *MemoryStore) MarkPublished(_ context.Context, id, workerID string, publishedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	if rec.LockedBy != workerID {
		return nil
	}
	rec.Status = StatusPublished
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = ""
	ts := publishedAt.UTC()
	rec.PublishedAt = &ts
	s.outbox[id] = rec
	return nil
}

// MarkFailed updates a leased record for retry or marks it StatusDead.
func (s *MemoryStore) MarkFailed(_ context.Context, id, workerID, errMsg string, nextAvailableAt time.Time, dead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	if rec.LockedBy != workerID {
		return nil
	}
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = errMsg
	if dead {
		rec.Status = StatusDead
	} else {
		rec.Status = StatusPending
		rec.AvailableAt = nextAvailableAt.UTC()
	}
	s.outbox[id] = rec
	return nil
}

// Prune removes published outbox records older than publishedBefore.
func (s *MemoryStore) Prune(_ context.Context, publishedBefore time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	kept := s.order[:0]
	for _, id := range s.order {
		rec, ok := s.outbox[id]
		if !ok {
			continue
		}
		if (limit <= 0 || int(deleted) < limit) &&
			rec.Status == StatusPublished &&
			rec.PublishedAt != nil &&
			rec.PublishedAt.Before(publishedBefore) {
			delete(s.outbox, id)
			deleted++
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
	return deleted, nil
}

// Get returns a copy of an outbox record by ID (helper for assertions in tests).
func (s *MemoryStore) Get(id string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return Record{}, false
	}
	rec.Payload = cloneBytes(rec.Payload)
	rec.Headers = cloneHeaders(rec.Headers)
	return rec, true
}

// RecordIfAbsent inserts a deduplication marker if (consumerGroup, messageID) is not present or expired.
func (s *MemoryStore) RecordIfAbsent(_ context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := inboxKey{consumerGroup: consumerGroup, messageID: messageID}
	if existing, ok := s.inbox[k]; ok && existing.expiresAt.After(processedAt) {
		return false, nil
	}
	s.inbox[k] = inboxRecord{
		topic:       topic,
		processedAt: processedAt.UTC(),
		expiresAt:   expiresAt.UTC(),
	}
	return true, nil
}

// PruneInbox deletes expired inbox entries.
func (s *MemoryStore) PruneInbox(_ context.Context, expiredBefore time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	for k, v := range s.inbox {
		if limit > 0 && int(deleted) >= limit {
			break
		}
		if v.expiresAt.Before(expiredBefore) {
			delete(s.inbox, k)
			deleted++
		}
	}
	return deleted, nil
}

// Acquire claims an idempotency key or returns the existing entry.
func (s *MemoryStore) Acquire(_ context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (AcquireResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := idemKey{scope: scope, key: key}
	if existing, ok := s.idemp[k]; ok && existing.ExpiresAt.After(now) {
		if existing.RequestHash != requestHash {
			return AcquireResult{Acquired: false, Entry: cloneEntry(existing)}, ErrIdempotencyPayloadMismatch
		}
		if existing.Status == IdempotencyCompleted {
			return AcquireResult{Acquired: false, Entry: cloneEntry(existing)}, nil
		}
		if existing.LockedUntil.After(now) {
			return AcquireResult{Acquired: false, Entry: cloneEntry(existing)}, ErrIdempotencyConflict
		}
	}

	entry := IdempotencyEntry{
		Scope:       scope,
		Key:         key,
		RequestHash: requestHash,
		Status:      IdempotencyInProgress,
		LockedUntil: lockedUntil.UTC(),
		ExpiresAt:   expiresAt.UTC(),
	}
	s.idemp[k] = entry
	return AcquireResult{Acquired: true, Entry: cloneEntry(entry)}, nil
}

// Complete stores the final HTTP response for an idempotency key.
func (s *MemoryStore) Complete(_ context.Context, scope, key string, status int, headers http.Header, body []byte, expiresAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := idemKey{scope: scope, key: key}
	entry, ok := s.idemp[k]
	if !ok {
		return nil
	}
	entry.Status = IdempotencyCompleted
	entry.ResponseStatus = status
	entry.ResponseHeaders = headers.Clone()
	entry.ResponseBody = cloneBytes(body)
	entry.ExpiresAt = expiresAt.UTC()
	s.idemp[k] = entry
	return nil
}

// Release removes an in-progress idempotency lock so clients can retry.
func (s *MemoryStore) Release(_ context.Context, scope, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.idemp, idemKey{scope: scope, key: key})
	return nil
}

// PruneIdempotency removes expired idempotency entries.
func (s *MemoryStore) PruneIdempotency(_ context.Context, expiredBefore time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	for k, v := range s.idemp {
		if limit > 0 && int(deleted) >= limit {
			break
		}
		if v.ExpiresAt.Before(expiredBefore) {
			delete(s.idemp, k)
			deleted++
		}
	}
	return deleted, nil
}

func cloneEntry(e IdempotencyEntry) IdempotencyEntry {
	e.ResponseHeaders = e.ResponseHeaders.Clone()
	e.ResponseBody = cloneBytes(e.ResponseBody)
	return e
}
