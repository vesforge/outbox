package core

import (
	"bytes"
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHashRequestLengthPrefixPreventsCollision(t *testing.T) {
	t.Parallel()
	a := hashRequest("POST", "/api\x00foo", "", []byte("bar"))
	b := hashRequest("POST", "/api", "foo", []byte("\x00bar"))
	if a == b {
		t.Fatal("hashRequest collided on NUL-containing path")
	}
}

func TestHTTPIdempotencyKeyHeaderValues(t *testing.T) {
	t.Parallel()
	calls := 0
	newHandler := func(require bool) http.Handler {
		return HTTPMiddleware(IdempotencyConfig{Store: NewMemoryStore(), RequireKey: require})(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls++; w.WriteHeader(http.StatusCreated) }))
	}
	do := func(h http.Handler, vals []string) int {
		req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("b"))
		req.Header["Idempotency-Key"] = vals
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr.Code
	}
	if c := do(newHandler(false), []string{"a", "b"}); c != http.StatusBadRequest {
		t.Fatalf("multiple values: got %d", c)
	}
	if c := do(newHandler(false), []string{""}); c != http.StatusBadRequest {
		t.Fatalf("explicit empty: got %d", c)
	}
	if c := do(newHandler(false), nil); c != http.StatusCreated {
		t.Fatalf("absent optional: got %d", c)
	}
	if c := do(newHandler(true), nil); c != http.StatusBadRequest {
		t.Fatalf("absent required: got %d", c)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}
}

func TestReadAndRestoreBodyEdges(t *testing.T) {
	t.Parallel()
	req := httptest.NewRequest(http.MethodPost, "/x", http.NoBody)
	if _, err := readAndRestoreBody(req, 10); err != nil || req.Body != http.NoBody {
		t.Fatalf("NoBody not preserved: err=%v", err)
	}
	req = httptest.NewRequest(http.MethodPost, "/x", bytes.NewReader([]byte("hello")))
	data, err := readAndRestoreBody(req, math.MaxInt64)
	if err != nil || string(data) != "hello" {
		t.Fatalf("MaxInt64 limit: %q %v", data, err)
	}
	req = httptest.NewRequest(http.MethodPost, "/x", bytes.NewReader([]byte("hello")))
	req.ContentLength = 5
	if _, err := readAndRestoreBody(req, 3); err != errBodyTooLarge {
		t.Fatalf("want errBodyTooLarge, got %v", err)
	}
}

func TestWithBackoffRaisesMax(t *testing.T) {
	t.Parallel()
	r, err := NewRelayer(NewMemoryStore(), publisherFunc(func(context.Context, Record) error { return nil }),
		WithBackoff(10*time.Second, 0), WithBackoff(time.Minute, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if r.maxBackoff < r.baseBackoff {
		t.Fatalf("maxBackoff %v < baseBackoff %v", r.maxBackoff, r.baseBackoff)
	}
}

func TestRelayerPublishTimeoutAndPanicStack(t *testing.T) {
	t.Parallel()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := NewMemoryStore()
	ob, _ := NewOutbox(store, WithOutboxClock(clock))
	if _, err := ob.Publish(context.Background(), Message{Topic: "t", Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	var remaining time.Duration
	r, _ := NewRelayer(store, publisherFunc(func(ctx context.Context, _ Record) error {
		dl, ok := ctx.Deadline()
		if !ok {
			t.Error("no deadline")
			return nil
		}
		remaining = time.Until(dl)
		return nil
	}), WithRelayerClock(clock), WithLeaseDuration(time.Hour), WithPublishTimeout(time.Minute))
	if _, err := r.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if remaining <= 0 || remaining > time.Minute {
		t.Fatalf("publish deadline remaining = %v", remaining)
	}

	err := func() error {
		rr, _ := NewRelayer(store, publisherFunc(func(context.Context, Record) error { panic("boom") }))
		return rr.safePublish(context.Background(), Record{})
	}()
	if err == nil || !strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), "goroutine") {
		t.Fatalf("panic error missing stack: %v", err)
	}
}
