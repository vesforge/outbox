package core

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultIdempotencyHeader           = "Idempotency-Key"
	defaultIdempotencyTTL              = 24 * time.Hour
	defaultIdempotencyLock             = 30 * time.Second
	defaultIdempotencyMaxBytes         = 1 << 20 // 1 MiB
	defaultIdempotencyMaxResponseBytes = 4 << 20 // 4 MiB
	defaultIdempotencyMaxKeyBytes      = 255
	defaultIdempotencyStoreTimeout     = 5 * time.Second
)

var errBodyTooLarge = errors.New("request body exceeds maximum allowed size")

// IdempotencyConfig configures HTTPMiddleware.
//
// SECURITY: on authenticated routes ScopeFunc MUST include the tenant or user
// identity (for example "user:42 POST /orders"), and the middleware MUST run
// after authentication so that identity is available. The default scope
// (method + path) is shared by every caller; without an identity component,
// two users sending the same Idempotency-Key and payload would receive each
// other's cached responses.
type IdempotencyConfig struct {
	Store                IdempotencyStore
	HeaderName           string
	TTL                  time.Duration
	LockDuration         time.Duration
	MaxBodyBytes         int64
	MaxResponseBodyBytes int64
	RequireKey           bool
	ScopeFunc            func(r *http.Request) string
	Clock                Clock
	OnError              func(error)
	Logger               *slog.Logger
}

func (c *IdempotencyConfig) withDefaults() IdempotencyConfig {
	cfg := *c
	if cfg.HeaderName == "" {
		cfg.HeaderName = defaultIdempotencyHeader
	}
	if cfg.TTL <= 0 {
		cfg.TTL = defaultIdempotencyTTL
	}
	if cfg.LockDuration <= 0 {
		cfg.LockDuration = defaultIdempotencyLock
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultIdempotencyMaxBytes
	}
	if cfg.MaxResponseBodyBytes <= 0 {
		cfg.MaxResponseBodyBytes = defaultIdempotencyMaxResponseBytes
	}
	if cfg.ScopeFunc == nil {
		cfg.ScopeFunc = func(r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}
	}
	if cfg.Clock == nil {
		cfg.Clock = RealClock{}
	}
	return cfg
}

func (c IdempotencyConfig) reportError(err error) {
	if err == nil {
		return
	}
	if c.OnError != nil {
		c.OnError(err)
		return
	}
	if c.Logger != nil {
		c.Logger.Error("idempotency store error", "err", err)
	}
}

// HTTPMiddleware returns a standard net/http middleware that enforces idempotency
// for unsafe HTTP methods using the configured Idempotency-Key header.
func HTTPMiddleware(rawCfg IdempotencyConfig) func(http.Handler) http.Handler {
	cfg := rawCfg.withDefaults()

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if cfg.Store == nil {
				http.Error(w, "idempotency store is not configured", http.StatusInternalServerError)
				return
			}
			if isSafeMethod(r.Method) {
				next.ServeHTTP(w, r)
				return
			}

			keyVals := r.Header.Values(cfg.HeaderName)
			if len(keyVals) == 0 {
				if cfg.RequireKey {
					http.Error(w, "missing "+cfg.HeaderName+" header", http.StatusBadRequest)
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			if len(keyVals) > 1 {
				http.Error(w, "multiple "+cfg.HeaderName+" headers", http.StatusBadRequest)
				return
			}
			key := strings.TrimSpace(keyVals[0])
			if !isValidIdempotencyKey(key) {
				http.Error(w, "invalid "+cfg.HeaderName+" header", http.StatusBadRequest)
				return
			}

			body, err := readAndRestoreBody(r, cfg.MaxBodyBytes)
			if err != nil {
				var maxErr *http.MaxBytesError
				switch {
				case errors.Is(err, errBodyTooLarge) || errors.As(err, &maxErr):
					http.Error(w, errBodyTooLarge.Error(), http.StatusRequestEntityTooLarge)
				case isTimeoutError(err):
					http.Error(w, "request body read timed out", http.StatusRequestTimeout)
				default:
					http.Error(w, "failed to read request body", http.StatusBadRequest)
				}
				return
			}

			reqHash := hashRequest(r.Method, r.URL.Path, r.URL.RawQuery, body)
			scope := normalizeScope(cfg.ScopeFunc(r))
			now := cfg.Clock.Now()

			res, err := cfg.Store.Acquire(r.Context(), scope, key, reqHash, now, now.Add(cfg.LockDuration), now.Add(cfg.TTL))
			if err != nil {
				switch {
				case errors.Is(err, ErrIdempotencyPayloadMismatch):
					http.Error(w, err.Error(), http.StatusUnprocessableEntity)
				case errors.Is(err, ErrIdempotencyConflict):
					w.Header().Set("Retry-After", "1")
					http.Error(w, err.Error(), http.StatusConflict)
				default:
					cfg.reportError(err)
					http.Error(w, "failed to acquire idempotency lock", http.StatusInternalServerError)
				}
				return
			}

			if !res.Acquired {
				if res.Entry.RequestHash != reqHash {
					http.Error(w, ErrIdempotencyPayloadMismatch.Error(), http.StatusUnprocessableEntity)
					return
				}
				if res.Entry.Status == IdempotencyInProgress {
					w.Header().Set("Retry-After", "1")
					http.Error(w, ErrIdempotencyConflict.Error(), http.StatusConflict)
					return
				}
				replayResponse(w, res.Entry)
				return
			}

			lockToken := res.Entry.LockToken
			release := func() {
				relCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), defaultIdempotencyStoreTimeout)
				defer cancel()
				if relErr := cfg.Store.Release(relCtx, scope, key, lockToken); relErr != nil {
					cfg.reportError(relErr)
				}
			}

			rec := newResponseRecorder(w, cfg.MaxResponseBodyBytes)
			completed := false
			defer func() {
				if !completed {
					release()
				}
			}()

			next.ServeHTTP(rec, r)
			completed = true

			if r.Context().Err() != nil && !rec.wroteHeader {
				release()
				return
			}

			status := rec.statusCode()
			respBytes := rec.body.Bytes()
			if status >= http.StatusInternalServerError || rec.overflowed || int64(len(respBytes)) > cfg.MaxResponseBodyBytes || hasSetCookieHeader(rec.headers) {
				release()
			} else {
				compCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), defaultIdempotencyStoreTimeout)
				compErr := cfg.Store.Complete(compCtx, scope, key, lockToken, status, filterHeaders(rec.headers), respBytes, cfg.Clock.Now().Add(cfg.TTL))
				cancel()
				if compErr != nil {
					cfg.reportError(compErr)
				}
			}

			if !rec.overflowed {
				writeRecordedResponse(w, rec)
			}
		})
	}
}

func isValidIdempotencyKey(key string) bool {
	if key == "" || len(key) > defaultIdempotencyMaxKeyBytes || !utf8.ValidString(key) {
		return false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x20 || key[i] == 0x7f {
			return false
		}
	}
	return true
}

func hasSetCookieHeader(h http.Header) bool {
	for k, vals := range h {
		if http.CanonicalHeaderKey(k) == "Set-Cookie" && len(vals) > 0 {
			return true
		}
	}
	return false
}

func normalizeScope(scope string) string {
	if len(scope) <= defaultIdempotencyMaxKeyBytes && utf8.ValidString(scope) && !strings.ContainsRune(scope, 0) {
		return scope
	}
	sum := sha256.Sum256([]byte(scope))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func hashRequest(method, path, rawQuery string, body []byte) string {
	h := sha256.New()
	var n [8]byte
	write := func(b []byte) {
		binary.BigEndian.PutUint64(n[:], uint64(len(b)))
		_, _ = h.Write(n[:])
		_, _ = h.Write(b)
	}
	write([]byte(method))
	write([]byte(path))
	write([]byte(rawQuery))
	write(body)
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
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	if r.ContentLength > maxBytes {
		return nil, errBodyTooLarge
	}
	orig := r.Body
	defer func() { _ = orig.Close() }()

	limit := maxBytes
	if limit < math.MaxInt64 {
		limit++
	}
	limited := io.LimitReader(orig, limit)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errBodyTooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

func replayResponse(w http.ResponseWriter, entry IdempotencyEntry) {
	copyHeaders(w.Header(), filterHeaders(entry.ResponseHeaders))
	w.Header().Set("X-Idempotent-Replayed", "true")
	status := entry.ResponseStatus
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if len(entry.ResponseBody) > 0 {
		_, _ = w.Write(entry.ResponseBody)
	}
}

func writeRecordedResponse(w http.ResponseWriter, rec *responseRecorder) {
	copyHeaders(w.Header(), rec.headers)
	w.WriteHeader(rec.statusCode())
	if rec.body.Len() > 0 {
		_, _ = w.Write(rec.body.Bytes())
	}
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		ck := http.CanonicalHeaderKey(k)
		if ck == "Vary" || ck == "Set-Cookie" {
			dst[ck] = append(dst[ck], vals...)
			continue
		}
		dst[ck] = append([]string(nil), vals...)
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
	for k, vals := range src {
		if http.CanonicalHeaderKey(k) != "Connection" {
			continue
		}
		for _, connVal := range vals {
			for _, tok := range strings.Split(connVal, ",") {
				if name := http.CanonicalHeaderKey(strings.TrimSpace(tok)); name != "" {
					excluded[name] = struct{}{}
				}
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

type responseRecorder struct {
	w            http.ResponseWriter
	headers      http.Header
	body         bytes.Buffer
	status       int
	wroteHeader  bool
	maxBodyBytes int64
	overflowed   bool
}

func newResponseRecorder(w http.ResponseWriter, maxBodyBytes int64) *responseRecorder {
	return &responseRecorder{
		w:            w,
		headers:      make(http.Header),
		status:       http.StatusOK,
		maxBodyBytes: maxBodyBytes,
	}
}

func (r *responseRecorder) Header() http.Header {
	if r.overflowed {
		return r.w.Header()
	}
	return r.headers
}

func (r *responseRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	if code >= 100 && code < 200 {
		return
	}
	r.status = code
	r.wroteHeader = true
}

func (r *responseRecorder) Unwrap() http.ResponseWriter {
	return r.w
}

func (r *responseRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	if len(p) > 0 && (r.statusCode() == http.StatusNoContent || r.statusCode() == http.StatusNotModified) {
		return 0, http.ErrBodyNotAllowed
	}
	if r.overflowed {
		return r.w.Write(p)
	}
	if r.maxBodyBytes > 0 && int64(len(p)) > r.maxBodyBytes-int64(r.body.Len()) {
		r.overflowed = true
		copyHeaders(r.w.Header(), r.headers)
		r.w.WriteHeader(r.statusCode())
		if r.body.Len() > 0 {
			_, flushErr := r.w.Write(r.body.Bytes())
			r.body = bytes.Buffer{}
			if flushErr != nil {
				return 0, flushErr
			}
		} else {
			r.body = bytes.Buffer{}
		}
		return r.w.Write(p)
	}
	return r.body.Write(p)
}

func (r *responseRecorder) Flush() {
	if !r.overflowed {
		r.wroteHeader = true
		r.overflowed = true
		copyHeaders(r.w.Header(), r.headers)
		r.w.WriteHeader(r.statusCode())
		if r.body.Len() > 0 {
			_, _ = r.w.Write(r.body.Bytes())
			r.body = bytes.Buffer{}
		}
	}
	_ = http.NewResponseController(r.w).Flush()
}

func (r *responseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(r.w).Hijack()
	if err == nil {
		r.overflowed = true
	}
	return conn, rw, err
}

func (r *responseRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
