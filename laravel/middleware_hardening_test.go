package outbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.laravel.com/db"
	"go.laravel.com/web"

	"github.com/vesforge/outbox/core"
)

func TestHashRequestLengthPrefixPreventsCollision(t *testing.T) {
	a := hashRequest("POST", "/api\x00foo", "", []byte("bar"))
	b := hashRequest("POST", "/api", "foo", []byte("\x00bar"))
	if a == b {
		t.Fatal("hashRequest collided on NUL-containing path")
	}
}

func TestIdempotencyKeyHeaderValues(t *testing.T) {
	calls := 0
	next := func(*web.Request) *web.Response { calls++; return web.Text("ok") }
	do := func(mw Idempotency, vals []string) int {
		r := httptest.NewRequest(http.MethodPost, "/a", strings.NewReader("b"))
		r.Header["Idempotency-Key"] = vals
		return mw.Handle(&web.Request{Request: r}, next).Status
	}
	opt := Idempotency{Store: core.NewMemoryStore()}
	if c := do(opt, []string{"a", "b"}); c != http.StatusBadRequest {
		t.Fatalf("multiple values: %d", c)
	}
	if c := do(opt, []string{""}); c != http.StatusBadRequest {
		t.Fatalf("explicit empty: %d", c)
	}
	if c := do(Idempotency{Store: core.NewMemoryStore(), RequireKey: true}, nil); c != http.StatusBadRequest {
		t.Fatalf("absent required: %d", c)
	}
	if c := do(opt, nil); c == http.StatusBadRequest || calls != 1 {
		t.Fatalf("absent optional: %d calls=%d", c, calls)
	}
}

func TestEmptyBodyWithContentLengthZeroIsCached(t *testing.T) {
	calls := 0
	mw := Idempotency{Store: core.NewMemoryStore()}
	next := func(*web.Request) *web.Response {
		calls++
		return &web.Response{Status: http.StatusCreated, Header: http.Header{"Content-Length": []string{"0"}}}
	}
	do := func() *web.Response {
		r := httptest.NewRequest(http.MethodPost, "/a", strings.NewReader("b"))
		r.Header.Set("Idempotency-Key", "k-empty")
		return mw.Handle(&web.Request{Request: r}, next)
	}
	do()
	res := do()
	if calls != 1 || res.Header.Get("X-Idempotent-Replayed") != "true" || res.Status != http.StatusCreated {
		t.Fatalf("expected replay of empty 201, calls=%d res=%+v", calls, res)
	}

	// Without an explicit Content-Length the nil body is still treated as a stream.
	if !isLikelyStreamedResponse(&web.Response{Status: http.StatusOK}) {
		t.Fatal("nil body without Content-Length: 0 must stay uncached")
	}
}

func TestCachedIdempotencyStoreReusedPerPool(t *testing.T) {
	pgDB := openStubDB(t, "pgcache", db.Postgres, &mockDBState{})
	ctx := pgDB.Context(context.Background())
	a, err := cachedIdempotencyStore(ctx, Config{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := cachedIdempotencyStore(ctx, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("expected the same store instance for repeated lookups on one pool")
	}
	if _, err := cachedIdempotencyStore(context.Background(), Config{}); !errors.Is(err, ErrDatabaseUnavailable) {
		t.Fatalf("expected ErrDatabaseUnavailable, got %v", err)
	}
}
