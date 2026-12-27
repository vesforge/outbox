package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"time"
)

const (
	defaultIdempotencyHeader   = "Idempotency-Key"
	defaultIdempotencyTTL      = 24 * time.Hour
	defaultIdempotencyLock     = 30 * time.Second
	defaultIdempotencyMaxBytes = 1 << 20 // 1 MiB
)

// IdempotencyConfig configures HTTPMiddleware.
type IdempotencyConfig struct {
	Store        IdempotencyStore
	HeaderName   string
	TTL          time.Duration
	LockDuration time.Duration
	MaxBodyBytes int64
	RequireKey   bool
	ScopeFunc    func(r *http.Request) string
	Clock        Clock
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

			key := r.Header.Get(cfg.HeaderName)
			if key == "" {
				if cfg.RequireKey {
					http.Error(w, "missing "+cfg.HeaderName+" header", http.StatusBadRequest)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			body, err := readAndRestoreBody(r, cfg.MaxBodyBytes)
			if err != nil {
				http.Error(w, "request body exceeds maximum allowed size", http.StatusRequestEntityTooLarge)
				return
			}

			sum := sha256.Sum256(body)
			reqHash := hex.EncodeToString(sum[:])
			scope := cfg.ScopeFunc(r)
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

			rec := newResponseRecorder()
			completed := false
			defer func() {
				if !completed {
					_ = cfg.Store.Release(r.Context(), scope, key)
				}
			}()

			next.ServeHTTP(rec, r)
			completed = true

			status := rec.statusCode()
			if status >= http.StatusInternalServerError {
				_ = cfg.Store.Release(r.Context(), scope, key)
			} else {
				_ = cfg.Store.Complete(r.Context(), scope, key, status, rec.headers.Clone(), rec.body.Bytes(), cfg.Clock.Now().Add(cfg.TTL))
			}

			writeRecordedResponse(w, rec)
		})
	}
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
	if r.Body == nil {
		return nil, nil
	}
	orig := r.Body
	limited := io.LimitReader(orig, maxBytes+1)
	data, err := io.ReadAll(limited)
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

func replayResponse(w http.ResponseWriter, entry IdempotencyEntry) {
	copyHeaders(w.Header(), entry.ResponseHeaders)
	w.Header().Set("X-Idempotent-Replayed", "true")
	status := entry.ResponseStatus
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(entry.ResponseBody)
}

func writeRecordedResponse(w http.ResponseWriter, rec *responseRecorder) {
	copyHeaders(w.Header(), rec.headers)
	w.WriteHeader(rec.statusCode())
	_, _ = w.Write(rec.body.Bytes())
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

type responseRecorder struct {
	headers     http.Header
	body        bytes.Buffer
	status      int
	wroteHeader bool
}

func newResponseRecorder() *responseRecorder {
	return &responseRecorder{
		headers: make(http.Header),
		status:  http.StatusOK,
	}
}

func (r *responseRecorder) Header() http.Header {
	return r.headers
}

func (r *responseRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	r.status = code
	r.wroteHeader = true
}

func (r *responseRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.body.Write(p)
}

func (r *responseRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
