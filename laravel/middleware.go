package outbox

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"net/http"
	"time"

	"go.laravel.com/web"

	"github.com/vesforge/outbox/core"
)

const (
	defaultHeaderName   = "Idempotency-Key"
	defaultTTL          = 24 * time.Hour
	defaultLockDuration = 30 * time.Second
	defaultMaxBodyBytes = 1 << 20 // 1 MiB
)

// Idempotency is a Laravel Go HTTP middleware that enforces idempotency for
// unsafe HTTP methods using an Idempotency-Key header.
//
// Its zero value uses the application's default database connection and
// sensible defaults (24h TTL, 30s lock lease, 1 MiB body limit).
type Idempotency struct {
	// Store optionally overrides database store resolution from the request context.
	Store core.IdempotencyStore

	// Connection names a configured Laravel Go database connection when Store is nil.
	Connection string

	// Schema optionally specifies the PostgreSQL schema when Store is nil.
	Schema string

	// TablePrefix optionally specifies the SQL table prefix when Store is nil.
	TablePrefix string

	// HeaderName sets the header carrying the client idempotency key.
	HeaderName string

	// TTL sets how long completed responses are cached for replay.
	TTL time.Duration

	// LockDuration sets how long an in-flight request holds the lock.
	LockDuration time.Duration

	// MaxBodyBytes caps the request body bytes buffered for SHA-256 hashing.
	MaxBodyBytes int64

	// RequireKey rejects unsafe requests missing the idempotency header with HTTP 400.
	RequireKey bool

	// ScopeFunc computes the namespace separating keys across routes or tenants.
	ScopeFunc func(r *web.Request) string

	// Clock supplies the current time for locks and expiry.
	Clock core.Clock
}

// Handle enforces idempotency around next and never caches 5xx or panicked responses.
func (m Idempotency) Handle(r *web.Request, next web.Next) *web.Response {
	if isSafeMethod(r.Method) {
		return next(r)
	}

	headerName := cmp.Or(m.HeaderName, defaultHeaderName)
	key := r.Header.Get(headerName)
	if key == "" {
		if m.RequireKey {
			return plainError(http.StatusBadRequest, "missing "+headerName+" header")
		}
		return next(r)
	}

	store := m.Store
	if store == nil {
		_, _, resolved, err := StoresFromContext(r, Config{
			Connection:  m.Connection,
			Schema:      m.Schema,
			TablePrefix: m.TablePrefix,
		})
		if err != nil {
			return plainError(http.StatusInternalServerError, "failed to resolve idempotency store")
		}
		store = resolved
	}

	maxBytes := m.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBodyBytes
	}
	body, err := readAndRestoreBody(r.Request, maxBytes)
	if err != nil {
		return plainError(http.StatusRequestEntityTooLarge, "request body exceeds maximum allowed size")
	}

	ttl := m.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	lockDuration := m.LockDuration
	if lockDuration <= 0 {
		lockDuration = defaultLockDuration
	}
	clock := m.Clock
	if clock == nil {
		clock = core.RealClock{}
	}

	scope := r.Method + " " + r.URL.Path
	if m.ScopeFunc != nil {
		scope = m.ScopeFunc(r)
	}

	sum := sha256.Sum256(body)
	reqHash := hex.EncodeToString(sum[:])
	now := clock.Now()

	res, err := store.Acquire(r, scope, key, reqHash, now, now.Add(lockDuration), now.Add(ttl))
	if err != nil {
		switch {
		case errors.Is(err, core.ErrIdempotencyPayloadMismatch):
			return plainError(http.StatusUnprocessableEntity, err.Error())
		case errors.Is(err, core.ErrIdempotencyConflict):
			resp := plainError(http.StatusConflict, err.Error())
			resp.Header.Set("Retry-After", "1")
			return resp
		default:
			return plainError(http.StatusInternalServerError, "failed to acquire idempotency lock")
		}
	}

	if !res.Acquired {
		if res.Entry.RequestHash != reqHash {
			return plainError(http.StatusUnprocessableEntity, core.ErrIdempotencyPayloadMismatch.Error())
		}
		if res.Entry.Status == core.IdempotencyInProgress {
			resp := plainError(http.StatusConflict, core.ErrIdempotencyConflict.Error())
			resp.Header.Set("Retry-After", "1")
			return resp
		}
		return replayWebResponse(res.Entry)
	}

	completed := false
	defer func() {
		if !completed {
			_ = store.Release(r, scope, key)
		}
	}()

	response := next(r)
	completed = true

	if response == nil {
		_ = store.Release(r, scope, key)
		return nil
	}

	status := cmp.Or(response.Status, http.StatusOK)
	if status >= http.StatusInternalServerError {
		_ = store.Release(r, scope, key)
		return response
	}

	headers := cloneHeader(response.Header)
	bodyCopy := bytes.Clone(response.Body)
	_ = store.Complete(r, scope, key, status, headers, bodyCopy, clock.Now().Add(ttl))
	return response
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func readAndRestoreBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, nil
	}
	orig := r.Body
	data, err := io.ReadAll(io.LimitReader(orig, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("body too large")
	}
	_ = orig.Close()
	r.Body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

func replayWebResponse(entry core.IdempotencyEntry) *web.Response {
	hdr := cloneHeader(entry.ResponseHeaders)
	hdr.Set("X-Idempotent-Replayed", "true")
	return &web.Response{
		Status: cmp.Or(entry.ResponseStatus, http.StatusOK),
		Header: hdr,
		Body:   bytes.Clone(entry.ResponseBody),
	}
}

func plainError(status int, msg string) *web.Response {
	return &web.Response{
		Status: status,
		Header: http.Header{"Content-Type": []string{"text/plain; charset=utf-8"}},
		Body:   []byte(msg + "\n"),
	}
}

func cloneHeader(src http.Header) http.Header {
	if src == nil {
		return http.Header{}
	}
	dst := make(http.Header, len(src))
	maps.Copy(dst, src)
	for k, vals := range dst {
		cp := make([]string, len(vals))
		copy(cp, vals)
		dst[k] = cp
	}
	return dst
}
