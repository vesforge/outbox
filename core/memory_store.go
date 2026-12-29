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
	mu     sync.Mutex
	outbox map[string]Record
	inbox  map[inboxKey]inboxRecord
	idemp  map[idemKey]IdempotencyEntry
	order  []string
}

var (
	_ OutboxStore           = (*MemoryStore)(nil)
	_ InboxStore            = (*MemoryStore)(nil)
	_ IdempotencyStore      = (*MemoryStore)(nil)
	_ OutboxFencedStore     = (*MemoryStore)(nil)
	_ OutboxReleaseStore    = (*MemoryStore)(nil)
	_ OutboxDeadLetterStore = (*MemoryStore)(nil)
)

// NewMemoryStore initializes a new MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		outbox: make(map[string]Record),
		inbox:  make(map[inboxKey]inboxRecord),
		idemp:  make(map[idemKey]IdempotencyEntry),
	}
}

// Outbox returns the OutboxStore handle for this MemoryStore.
func (s *MemoryStore) Outbox() OutboxStore { return s }

// Inbox returns the InboxStore handle for this MemoryStore.
func (s *MemoryStore) Inbox() InboxStore { return s }

// Idempotency returns the IdempotencyStore handle for this MemoryStore.
func (s *MemoryStore) Idempotency() IdempotencyStore { return s }

// Insert stores a new outbox record.
func (s *MemoryStore) Insert(_ context.Context, rec Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.outbox[rec.ID]; exists {
		return ErrDuplicateMessageID
	}
	rec.Payload = cloneBytes(rec.Payload)
	if rec.Payload == nil {
		rec.Payload = []byte{}
	}
	rec.Headers = cloneHeaders(rec.Headers)
	rec.AvailableAt = rec.AvailableAt.UTC().Truncate(time.Microsecond)
	rec.CreatedAt = rec.CreatedAt.UTC().Truncate(time.Microsecond)
	if rec.LockedUntil != nil {
		lu := rec.LockedUntil.UTC().Truncate(time.Microsecond)
		rec.LockedUntil = &lu
	}
	if rec.PublishedAt != nil {
		pa := rec.PublishedAt.UTC().Truncate(time.Microsecond)
		rec.PublishedAt = &pa
	}
	s.order = append(s.order, rec.ID)
	s.outbox[rec.ID] = rec
	return nil
}

// ClaimBatch leases up to limit ready records (pending first, then expired processing leases).
func (s *MemoryStore) ClaimBatch(_ context.Context, workerID string, limit int, leaseDuration time.Duration, now time.Time) ([]Record, error) {
	if workerID == "" {
		return nil, ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		return nil, nil
	}

	nowUTC := now.UTC().Truncate(time.Microsecond)
	var pending []Record
	var expired []Record
	for _, id := range s.order {
		rec := s.outbox[id]
		if rec.Status == StatusPending && !rec.AvailableAt.After(nowUTC) {
			pending = append(pending, rec)
		} else if rec.Status == StatusProcessing && rec.LockedUntil != nil && !rec.LockedUntil.After(nowUTC) {
			expired = append(expired, rec)
		}
	}
	sortByAvailableAndID := func(recs []Record) {
		sort.Slice(recs, func(i, j int) bool {
			if !recs[i].AvailableAt.Equal(recs[j].AvailableAt) {
				return recs[i].AvailableAt.Before(recs[j].AvailableAt)
			}
			return recs[i].ID < recs[j].ID
		})
	}
	sortByAvailableAndID(pending)
	sort.Slice(expired, func(i, j int) bool {
		if !expired[i].LockedUntil.Equal(*expired[j].LockedUntil) {
			return expired[i].LockedUntil.Before(*expired[j].LockedUntil)
		}
		return expired[i].ID < expired[j].ID
	})

	selected := pending
	if len(selected) > limit {
		selected = selected[:limit]
	} else if rem := limit - len(selected); rem > 0 && len(expired) > 0 {
		if len(expired) > rem {
			expired = expired[:rem]
		}
		selected = append(selected, expired...)
	}
	sortByAvailableAndID(selected)

	claimed := make([]Record, 0, len(selected))
	leaseEnd := nowUTC.Add(leaseDuration).Truncate(time.Microsecond)
	for _, rec := range selected {
		rec.Status = StatusProcessing
		rec.Attempts++
		rec.LockedBy = workerID
		until := leaseEnd
		rec.LockedUntil = &until
		s.outbox[rec.ID] = rec

		out := rec
		out.Payload = cloneBytes(rec.Payload)
		out.Headers = cloneHeaders(rec.Headers)
		if rec.LockedUntil != nil {
			lu := *rec.LockedUntil
			out.LockedUntil = &lu
		}
		if rec.PublishedAt != nil {
			pa := *rec.PublishedAt
			out.PublishedAt = &pa
		}
		claimed = append(claimed, out)
	}
	return claimed, nil
}

// MarkPublished transitions a leased record to StatusPublished.
func (s *MemoryStore) MarkPublished(_ context.Context, id, workerID string, publishedAt time.Time) error {
	if workerID == "" {
		return ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	if rec.Status != StatusProcessing || rec.LockedBy != workerID {
		return nil
	}
	rec.Status = StatusPublished
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = ""
	ts := publishedAt.UTC().Truncate(time.Microsecond)
	rec.PublishedAt = &ts
	s.outbox[id] = rec
	return nil
}

// MarkFailed updates a leased record for retry or marks it StatusDead.
func (s *MemoryStore) MarkFailed(_ context.Context, id, workerID, errMsg string, nextAvailableAt time.Time, dead bool) error {
	if workerID == "" {
		return ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	if rec.Status != StatusProcessing || rec.LockedBy != workerID {
		return nil
	}
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = errMsg
	if dead {
		rec.Status = StatusDead
	} else {
		rec.Status = StatusPending
		rec.AvailableAt = nextAvailableAt.UTC().Truncate(time.Microsecond)
	}
	s.outbox[id] = rec
	return nil
}

// ReleasePending returns a claimed-but-unattempted record to pending without burning an attempt.
// It preserves AvailableAt and fences on expectedLockedUntil.
func (s *MemoryStore) ReleasePending(_ context.Context, id, workerID string, expectedLockedUntil time.Time) error {
	if workerID == "" {
		return ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok || rec.Status != StatusProcessing || rec.LockedBy != workerID {
		return nil
	}
	want := expectedLockedUntil.UTC().Truncate(time.Microsecond)
	if rec.LockedUntil == nil || !rec.LockedUntil.UTC().Truncate(time.Microsecond).Equal(want) {
		return nil
	}
	rec.Status = StatusPending
	if rec.Attempts > 0 {
		rec.Attempts--
	}
	rec.LockedBy = ""
	rec.LockedUntil = nil
	s.outbox[id] = rec
	return nil
}

// MarkPublishedFenced transitions a leased record to StatusPublished when locked_until matches expectedLockedUntil.
func (s *MemoryStore) MarkPublishedFenced(_ context.Context, id, workerID string, expectedLockedUntil, publishedAt time.Time) error {
	if workerID == "" {
		return ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	want := expectedLockedUntil.UTC().Truncate(time.Microsecond)
	if rec.Status != StatusProcessing || rec.LockedBy != workerID || rec.LockedUntil == nil || !rec.LockedUntil.UTC().Truncate(time.Microsecond).Equal(want) {
		return nil
	}
	rec.Status = StatusPublished
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = ""
	ts := publishedAt.UTC().Truncate(time.Microsecond)
	rec.PublishedAt = &ts
	s.outbox[id] = rec
	return nil
}

// MarkFailedFenced updates a leased record for retry or marks it StatusDead when locked_until matches expectedLockedUntil.
func (s *MemoryStore) MarkFailedFenced(_ context.Context, id, workerID, errMsg string, expectedLockedUntil, nextAvailableAt time.Time, dead bool) error {
	if workerID == "" {
		return ErrEmptyWorkerID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok {
		return ErrRecordNotFound
	}
	want := expectedLockedUntil.UTC().Truncate(time.Microsecond)
	if rec.Status != StatusProcessing || rec.LockedBy != workerID || rec.LockedUntil == nil || !rec.LockedUntil.UTC().Truncate(time.Microsecond).Equal(want) {
		return nil
	}
	rec.LockedBy = ""
	rec.LockedUntil = nil
	rec.LastError = errMsg
	if dead {
		rec.Status = StatusDead
	} else {
		rec.Status = StatusPending
		rec.AvailableAt = nextAvailableAt.UTC().Truncate(time.Microsecond)
	}
	s.outbox[id] = rec
	return nil
}

// PruneOutbox removes up to limit published outbox records older than publishedBefore.
func (s *MemoryStore) PruneOutbox(_ context.Context, publishedBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = DefaultPruneLimit
	}
	cutoff := publishedBefore.UTC().Truncate(time.Microsecond)
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	kept := s.order[:0]
	for _, id := range s.order {
		rec, ok := s.outbox[id]
		if !ok {
			continue
		}
		if int(deleted) < limit &&
			rec.Status == StatusPublished &&
			rec.PublishedAt != nil &&
			rec.PublishedAt.Before(cutoff) {
			delete(s.outbox, id)
			deleted++
			continue
		}
		kept = append(kept, id)
	}
	clear(s.order[len(kept):])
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
	if rec.LockedUntil != nil {
		t := *rec.LockedUntil
		rec.LockedUntil = &t
	}
	if rec.PublishedAt != nil {
		t := *rec.PublishedAt
		rec.PublishedAt = &t
	}
	return rec, true
}

// RecordIfAbsent inserts a deduplication marker if (consumerGroup, messageID) is not present or expired.
func (s *MemoryStore) RecordIfAbsent(_ context.Context, consumerGroup, messageID, topic string, processedAt, expiresAt time.Time) (bool, error) {
	processedUTC := processedAt.UTC().Truncate(time.Microsecond)
	expiresUTC := expiresAt.UTC().Truncate(time.Microsecond)
	s.mu.Lock()
	defer s.mu.Unlock()

	k := inboxKey{consumerGroup: consumerGroup, messageID: messageID}
	if existing, ok := s.inbox[k]; ok && existing.expiresAt.After(processedUTC) {
		return false, nil
	}
	s.inbox[k] = inboxRecord{
		topic:       topic,
		processedAt: processedUTC,
		expiresAt:   expiresUTC,
	}
	return true, nil
}

// PruneInbox deletes up to limit expired inbox entries.
func (s *MemoryStore) PruneInbox(_ context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = DefaultPruneLimit
	}
	cutoff := expiredBefore.UTC().Truncate(time.Microsecond)
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	for k, v := range s.inbox {
		if int(deleted) >= limit {
			break
		}
		if v.expiresAt.Before(cutoff) {
			delete(s.inbox, k)
			deleted++
		}
	}
	return deleted, nil
}

// Acquire claims an idempotency key or returns the existing entry.
func (s *MemoryStore) Acquire(_ context.Context, scope, key, requestHash string, now, lockedUntil, expiresAt time.Time) (AcquireResult, error) {
	token, err := GenerateLockToken()
	if err != nil {
		return AcquireResult{}, err
	}
	nowUTC := now.UTC().Truncate(time.Microsecond)
	lockedUTC := lockedUntil.UTC().Truncate(time.Microsecond)
	expiresUTC := expiresAt.UTC().Truncate(time.Microsecond)

	s.mu.Lock()
	defer s.mu.Unlock()

	k := idemKey{scope: scope, key: key}
	if existing, ok := s.idemp[k]; ok && existing.ExpiresAt.After(nowUTC) {
		if existing.RequestHash != requestHash {
			return AcquireResult{Acquired: false, Entry: cloneEntryPublic(existing)}, ErrIdempotencyPayloadMismatch
		}
		if existing.Status == IdempotencyCompleted {
			return AcquireResult{Acquired: false, Entry: cloneEntryPublic(existing)}, nil
		}
		if existing.LockedUntil.After(nowUTC) {
			return AcquireResult{Acquired: false, Entry: cloneEntryPublic(existing)}, ErrIdempotencyConflict
		}
	}

	entry := IdempotencyEntry{
		Scope:       scope,
		Key:         key,
		RequestHash: requestHash,
		Status:      IdempotencyInProgress,
		LockToken:   token,
		LockedUntil: lockedUTC,
		ExpiresAt:   expiresUTC,
	}
	s.idemp[k] = entry
	return AcquireResult{Acquired: true, Entry: cloneEntry(entry)}, nil
}

// Complete stores the final HTTP response for an acquired idempotency key matching lockToken.
func (s *MemoryStore) Complete(_ context.Context, scope, key, lockToken string, status int, headers http.Header, body []byte, expiresAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := idemKey{scope: scope, key: key}
	entry, ok := s.idemp[k]
	if !ok || entry.Status != IdempotencyInProgress || lockToken == "" || entry.LockToken != lockToken {
		return nil
	}
	entry.Status = IdempotencyCompleted
	entry.ResponseStatus = status
	entry.ResponseHeaders = headers.Clone()
	entry.ResponseBody = cloneBytes(body)
	entry.ExpiresAt = expiresAt.UTC().Truncate(time.Microsecond)
	s.idemp[k] = entry
	return nil
}

// Release removes an in-progress idempotency lock matching lockToken so clients can retry.
func (s *MemoryStore) Release(_ context.Context, scope, key, lockToken string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := idemKey{scope: scope, key: key}
	entry, ok := s.idemp[k]
	if !ok || entry.Status != IdempotencyInProgress || lockToken == "" || entry.LockToken != lockToken {
		return nil
	}
	delete(s.idemp, k)
	return nil
}

// PruneIdempotency removes up to limit expired idempotency entries.
func (s *MemoryStore) PruneIdempotency(_ context.Context, expiredBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = DefaultPruneLimit
	}
	cutoff := expiredBefore.UTC().Truncate(time.Microsecond)
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	for k, v := range s.idemp {
		if int(deleted) >= limit {
			break
		}
		if v.ExpiresAt.Before(cutoff) {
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

func cloneEntryPublic(e IdempotencyEntry) IdempotencyEntry {
	e = cloneEntry(e)
	e.LockToken = ""
	return e
}

// RequeueDead moves a dead record back to pending with attempts reset.
func (s *MemoryStore) RequeueDead(_ context.Context, id string, availableAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.outbox[id]
	if !ok || rec.Status != StatusDead {
		return ErrRecordNotFound
	}
	rec.Status = StatusPending
	rec.Attempts = 0
	rec.AvailableAt = availableAt.UTC().Truncate(time.Microsecond)
	rec.LockedBy = ""
	rec.LockedUntil = nil
	s.outbox[id] = rec
	return nil
}

// PruneDead removes up to limit dead records created before createdBefore.
func (s *MemoryStore) PruneDead(_ context.Context, createdBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = DefaultPruneLimit
	}
	cutoff := createdBefore.UTC().Truncate(time.Microsecond)
	s.mu.Lock()
	defer s.mu.Unlock()

	var deleted int64
	kept := s.order[:0]
	for _, id := range s.order {
		rec, ok := s.outbox[id]
		if !ok {
			continue
		}
		if int(deleted) < limit && rec.Status == StatusDead && rec.CreatedAt.Before(cutoff) {
			delete(s.outbox, id)
			deleted++
			continue
		}
		kept = append(kept, id)
	}
	clear(s.order[len(kept):])
	s.order = kept
	return deleted, nil
}
