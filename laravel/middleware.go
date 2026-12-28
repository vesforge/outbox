package outbox

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"go.laravel.com/web"

	"github.com/vesforge/outbox/core"
)

const (
	defaultHeaderName           = "Idempotency-Key"
	defaultTTL                  = 24 * time.Hour
	defaultLockDuration         = 30 * time.Second
	defaultMaxBodyBytes         = 1 << 20 // 1 MiB
	defaultMaxResponseBodyBytes = 4 << 20 // 4 MiB
	defaultMaxKeyBytes          = 255
	defaultStoreTimeout         = 5 * time.Second
)

var errBodyTooLarge = errors.New("request body exceeds maximum allowed size")

// Idempotency is a Laravel Go HTTP middleware that enforces idempotency for
// unsafe HTTP methods using an Idempotency-Key header.
//
// Its zero value uses the application's default database connection and
// sensible defaults (24h TTL, 30s lock lease, 1 MiB request limit, 4 MiB response limit).
//
// Note: go.laravel.com/web.Response.stream is unexported in v0.7.0, so streamed/file
// responses are detected conservatively: any response with X-Accel-Buffering: no
// (Stream, StreamJSON, Events, StreamEvents, StreamDownload, Attachment) or a nil
// Body on statuses other than 204, 304, and 3xx (File, Download, custom streams)
// releases the idempotency key rather than caching an incomplete payload.
// Responses setting cookies (via WithCookie or raw Set-Cookie headers) are also
// skipped.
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

	// MaxResponseBodyBytes caps the response body size cached for replay (default: 4 MiB).
	MaxResponseBodyBytes int64

	// RequireKey rejects unsafe requests missing the idempotency header with HTTP 400.
	RequireKey bool

	// ScopeFunc computes the namespace separating keys across routes or tenants.
	ScopeFunc func(r *web.Request) string

	// Clock supplies the current time for locks and expiry.
	Clock core.Clock

	// OnError receives errors returned by store Complete/Release operations.
	OnError func(error)

	// Logger logs store Complete/Release errors when OnError is nil.
	Logger *slog.Logger
}

func (m Idempotency) reportError(err error) {
	if err == nil {
		return
	}
	if m.OnError != nil {
		m.OnError(err)
		return
	}
	if m.Logger != nil {
		m.Logger.Error("idempotency store error", "err", err)
	}
}

// Handle enforces idempotency around next and never caches 5xx, panicked,
// oversized, cookie-setting, or likely-streamed responses.
func (m Idempotency) Handle(r *web.Request, next web.Next) *web.Response {
	if isSafeMethod(r.Method) {
		return next(r)
	}

	headerName := cmp.Or(m.HeaderName, defaultHeaderName)
	rawKey := r.Header.Get(headerName)
	if rawKey == "" {
		if m.RequireKey {
			return plainError(http.StatusBadRequest, "missing "+headerName+" header")
		}
		return next(r)
	}
	key := strings.TrimSpace(rawKey)
	if !isValidIdempotencyKey(key) {
		return plainError(http.StatusBadRequest, "invalid "+headerName+" header")
	}

	store := m.Store
	if store == nil {
		stores, err := StoresFromContext(r, Config{
			Connection:  m.Connection,
			Schema:      m.Schema,
			TablePrefix: m.TablePrefix,
		})
		if err != nil {
			m.reportError(err)
			return plainError(http.StatusInternalServerError, "failed to resolve idempotency store")
		}
		store = stores.Idempotency()
	}

	maxBytes := m.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBodyBytes
	}
	body, err := readAndRestoreBody(r.Request, maxBytes)
	if err != nil {
		var maxErr *http.MaxBytesError
		var webErr *web.Error
		switch {
		case errors.Is(err, errBodyTooLarge) || errors.As(err, &maxErr):
			return plainError(http.StatusRequestEntityTooLarge, errBodyTooLarge.Error())
		case errors.As(err, &webErr) && webErr.Status == http.StatusRequestEntityTooLarge:
			return plainError(http.StatusRequestEntityTooLarge, errBodyTooLarge.Error())
		case errors.As(err, &webErr) && webErr.Status >= 400:
			return web.Fail(err)
		case isTimeoutError(err):
			return plainError(http.StatusRequestTimeout, "request body read timed out")
		default:
			return plainError(http.StatusBadRequest, "failed to read request body")
		}
	}

	maxRespBytes := m.MaxResponseBodyBytes
	if maxRespBytes <= 0 {
		maxRespBytes = defaultMaxResponseBodyBytes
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
	if len(scope) > defaultMaxKeyBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		sum := sha256.Sum256([]byte(scope))
		scope = "sha256:" + hex.EncodeToString(sum[:])
	}

	reqHash := hashRequest(r.Method, r.URL.Path, r.URL.RawQuery, body)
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
			m.reportError(err)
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

	lockToken := res.Entry.LockToken
	release := func() {
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), defaultStoreTimeout)
		defer cancel()
		if relErr := store.Release(relCtx, scope, key, lockToken); relErr != nil {
			m.reportError(relErr)
		}
	}

	completed := false
	defer func() {
		if !completed {
			release()
		}
	}()

	response := next(r)
	completed = true

	if response == nil {
		release()
		return nil
	}

	status := cmp.Or(response.Status, http.StatusOK)
	if status >= http.StatusInternalServerError ||
		hasCookies(response) ||
		int64(len(response.Body)) > maxRespBytes ||
		isLikelyStreamedResponse(response) {
		release()
		return response
	}

	headers := filterHeaders(response.Header)
	bodyCopy := bytes.Clone(response.Body)
	compCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), defaultStoreTimeout)
	compErr := store.Complete(compCtx, scope, key, lockToken, status, headers, bodyCopy, clock.Now().Add(ttl))
	cancel()
	if compErr != nil {
		m.reportError(compErr)
	}
	return response
}

func hasCookies(res *web.Response) bool {
	if len(res.Cookies()) > 0 {
		return true
	}
	return res.Header != nil && len(res.Header.Values("Set-Cookie")) > 0
}

func isLikelyStreamedResponse(res *web.Response) bool {
	if res.Header != nil && strings.EqualFold(res.Header.Get("X-Accel-Buffering"), "no") {
		return true
	}
	if res.Body != nil {
		return false
	}
	status := cmp.Or(res.Status, http.StatusOK)
	if status == http.StatusNoContent || status == http.StatusNotModified || (status >= 300 && status < 400) {
		return false
	}
	return true
}

func isValidIdempotencyKey(key string) bool {
	if key == "" || len(key) > defaultMaxKeyBytes || !utf8.ValidString(key) {
		return false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x20 || key[i] == 0x7f {
			return false
		}
	}
	return true
}

func hashRequest(method, path, rawQuery string, body []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(method))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(path))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(rawQuery))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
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
	defer func() { _ = orig.Close() }()

	data, err := io.ReadAll(io.LimitReader(orig, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errBodyTooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

func replayWebResponse(entry core.IdempotencyEntry) *web.Response {
	hdr := filterHeaders(entry.ResponseHeaders)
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

var hopByHopHeaders = map[string]struct{}{
	"Connection":          {},
	"Proxy-Connection":    {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {},
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
	"Date":                {},
	"Set-Cookie":          {},
}

func filterHeaders(src http.Header) http.Header {
	if len(src) == 0 {
		return http.Header{}
	}
	excluded := make(map[string]struct{})
	for _, connVal := range src.Values("Connection") {
		for _, tok := range strings.Split(connVal, ",") {
			if name := http.CanonicalHeaderKey(strings.TrimSpace(tok)); name != "" {
				excluded[name] = struct{}{}
			}
		}
	}
	dst := make(http.Header, len(src))
	for k, vals := range src {
		ck := http.CanonicalHeaderKey(k)
		if _, skip := hopByHopHeaders[ck]; skip {
			continue
		}
		if _, skip := excluded[ck]; skip {
			continue
		}
		dst[k] = append([]string(nil), vals...)
	}
	return dst
}
