package outbox

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/web"

	"github.com/vesforge/outbox/core"
)

func TestInterfaceCompliance(t *testing.T) {
	var _ laravel.Package = New(Config{})
	var _ laravel.Command = (*relayCommand)(nil)
	var _ laravel.Command = (*pruneCommand)(nil)
}

func TestIdempotencyMiddlewareSafeMethodPassesThrough(t *testing.T) {
	store := core.NewMemoryStore()
	mw := Idempotency{Store: store, RequireKey: true}

	var calls int
	req := &web.Request{Request: httptest.NewRequest(http.MethodGet, "/api/v1/shipments", nil)}
	res := mw.Handle(req, func(*web.Request) *web.Response {
		calls++
		return &web.Response{Status: http.StatusOK, Body: []byte(`{"ok":true}`)}
	})

	if calls != 1 || res.Status != http.StatusOK {
		t.Fatalf("expected GET passthrough with 200, got calls=%d status=%d", calls, res.Status)
	}
}

func TestIdempotencyMiddlewareReplayPayloadMismatchAnd5xx(t *testing.T) {
	store := core.NewMemoryStore()
	mw := Idempotency{
		Store:        store,
		TTL:          time.Hour,
		LockDuration: 30 * time.Second,
	}

	var calls atomic.Int32
	next := func(*web.Request) *web.Response {
		calls.Add(1)
		return &web.Response{
			Status: http.StatusCreated,
			Header: http.Header{"Content-Type": []string{"application/json"}},
			Body:   []byte(`{"shipment_id":"shp-1"}`),
		}
	}

	// First POST executes handler.
	httpReq1 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":1000}`))
	httpReq1.Header.Set("Idempotency-Key", "k-1")
	res1 := mw.Handle(&web.Request{Request: httpReq1}, next)
	if res1.Status != http.StatusCreated || calls.Load() != 1 {
		t.Fatalf("first POST expected 201 and 1 call, got status=%d calls=%d", res1.Status, calls.Load())
	}

	// Replay returns cached 201 without calling handler again.
	httpReq2 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":1000}`))
	httpReq2.Header.Set("Idempotency-Key", "k-1")
	res2 := mw.Handle(&web.Request{Request: httpReq2}, next)
	if res2.Status != http.StatusCreated || res2.Header.Get("X-Idempotent-Replayed") != "true" || calls.Load() != 1 {
		t.Fatalf("replay expected 201/replayed/1 call, got status=%d replayed=%q calls=%d",
			res2.Status, res2.Header.Get("X-Idempotent-Replayed"), calls.Load())
	}

	// Same key with different payload returns 422.
	httpReq3 := httptest.NewRequest(http.MethodPost, "/api/v1/shipments", bytes.NewBufferString(`{"cod":2000}`))
	httpReq3.Header.Set("Idempotency-Key", "k-1")
	res3 := mw.Handle(&web.Request{Request: httpReq3}, next)
	if res3.Status != http.StatusUnprocessableEntity {
		t.Fatalf("mismatch expected 422, got %d", res3.Status)
	}

	// 5xx response is never cached; retry succeeds.
	var errCalls atomic.Int32
	flakyNext := func(*web.Request) *web.Response {
		if errCalls.Add(1) == 1 {
			return &web.Response{Status: http.StatusInternalServerError, Body: []byte("boom")}
		}
		return &web.Response{Status: http.StatusOK, Body: []byte("ok")}
	}

	httpReq4 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	httpReq4.Header.Set("Idempotency-Key", "k-5xx")
	res4 := mw.Handle(&web.Request{Request: httpReq4}, flakyNext)
	if res4.Status != http.StatusInternalServerError {
		t.Fatalf("expected 500 on first flaky call, got %d", res4.Status)
	}

	httpReq5 := httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewBufferString(`{"id":"p-1"}`))
	httpReq5.Header.Set("Idempotency-Key", "k-5xx")
	res5 := mw.Handle(&web.Request{Request: httpReq5}, flakyNext)
	if res5.Status != http.StatusOK || errCalls.Load() != 2 {
		t.Fatalf("expected 200 after retry and 2 calls, got status=%d calls=%d", res5.Status, errCalls.Load())
	}
}
