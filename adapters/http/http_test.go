package httpbreaker_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	httpbreaker "github.com/jeremiasgehm/data-breaker-sdk/adapters/http"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

func TestTransportStaleCacheDataQualityAndHeaders(t *testing.T) {
	var mode atomic.Int32 // 0=ok, 1=bad-json, 2=503, 3=404
	var upstreamHits atomic.Int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch mode.Load() {
		case 0:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"score":91,"records":500}`))
		case 1:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{corrupt-json`))
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"overloaded"}`))
		case 3:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"not found"}`))
		}
	}))
	defer upstream.Close()

	var mu sync.Mutex
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}

	cache := breaker.NewMemoryCache[httpbreaker.CachedResponse]()
	db := breaker.MustNew(breaker.Config[httpbreaker.CachedResponse]{
		Name:            "partner-http-api",
		MaxFailures:     2,
		RecoveryTimeout: 5 * time.Minute,
		Cache:           cache,
		MaxStaleness:    10 * time.Minute,
		Clock:           clock,
		Validator: func(_ context.Context, resp httpbreaker.CachedResponse) error {
			if !json.Valid(resp.Body) {
				return errors.New("invalid JSON payload")
			}
			return nil
		},
	}, nil)

	tr, err := httpbreaker.NewTransport(db, httpbreaker.TransportOptions{Base: upstream.Client().Transport})
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := &http.Client{Transport: tr}

	// 1. Live healthy 200 OK -> LIVE, not stale, populates cache.
	resp, err := client.Get(upstream.URL)
	if err != nil {
		t.Fatalf("live GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpbreaker.HeaderSource) != "LIVE" || resp.Header.Get(httpbreaker.HeaderStale) != "false" {
		t.Fatalf("unexpected live response: status=%d headers=%v", resp.StatusCode, resp.Header)
	}
	if string(body) != `{"score":91,"records":500}` {
		t.Fatalf("unexpected body: %s", string(body))
	}

	// 2. 404 Not Found is NOT a circuit failure -> passes through cleanly without tripping.
	mode.Store(3)
	resp, err = client.Get(upstream.URL)
	if err != nil {
		t.Fatalf("404 GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 pass-through, got %d", resp.StatusCode)
	}
	// Restore good cached snapshot before testing quality gate.
	mode.Store(0)
	resp, _ = client.Get(upstream.URL)
	_ = resp.Body.Close()

	// 3. Advance 1m; upstream returns 200 with corrupt JSON -> Data Quality Gate serves stale cache!
	advance(1 * time.Minute)
	mode.Store(1)
	resp, err = client.Get(upstream.URL)
	if err != nil {
		t.Fatalf("quality-degraded GET failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get(httpbreaker.HeaderSource) != "CACHE" || resp.Header.Get(httpbreaker.HeaderStale) != "true" {
		t.Fatalf("expected stale cache headers, got %v", resp.Header)
	}
	if resp.Header.Get(httpbreaker.HeaderCacheAge) != "1m0s" {
		t.Fatalf("expected cache age 1m0s, got %q", resp.Header.Get(httpbreaker.HeaderCacheAge))
	}
	if string(body) != `{"score":91,"records":500}` {
		t.Fatalf("expected last good cached body, got %s", string(body))
	}

	// 4. Upstream returns 503 -> 2nd failure trips circuit OPEN; serves stale cache.
	mode.Store(2)
	resp, err = client.Get(upstream.URL)
	if err != nil {
		t.Fatalf("503 degraded GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.Header.Get(httpbreaker.HeaderState) != "OPEN" {
		t.Fatalf("expected OPEN state header, got %q", resp.Header.Get(httpbreaker.HeaderState))
	}

	// 5. Subsequent call while OPEN must NOT hit upstream server.
	hitsBefore := upstreamHits.Load()
	resp, err = client.Get(upstream.URL)
	if err != nil {
		t.Fatalf("open-circuit cached GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if upstreamHits.Load() != hitsBefore {
		t.Fatalf("expected upstream not to be called while OPEN; hits before=%d after=%d", hitsBefore, upstreamHits.Load())
	}
}

func TestMiddlewareAndMetricsHandler(t *testing.T) {
	var fail atomic.Bool
	metrics := breaker.NewMetricsObserver("api-endpoint")
	cache := breaker.NewMemoryCache[httpbreaker.CachedResponse]()

	db := breaker.MustNew(breaker.Config[httpbreaker.CachedResponse]{
		Name:        "api-endpoint",
		MaxFailures: 1,
		Cache:       cache,
		Observer:    metrics,
	}, nil)

	mw, err := httpbreaker.Middleware(db, httpbreaker.MiddlewareOptions{})
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}

	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("db down"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	// 1. Healthy request populates cache.
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/data", nil))
	if rr.Code != http.StatusOK || rr.Header().Get(httpbreaker.HeaderSource) != "LIVE" {
		t.Fatalf("expected 200 LIVE, got code=%d headers=%v", rr.Code, rr.Header())
	}

	// 2. Downstream fails with 500 -> middleware serves stale cache and opens circuit.
	fail.Store(true)
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/data", nil))
	if rr.Code != http.StatusOK || rr.Header().Get(httpbreaker.HeaderSource) != "CACHE" || rr.Body.String() != `{"ok":true}` {
		t.Fatalf("expected cached 200 fallback, got code=%d source=%s body=%s",
			rr.Code, rr.Header().Get(httpbreaker.HeaderSource), rr.Body.String())
	}

	// 3. MetricsHandler exposes Prometheus metrics.
	mrr := httptest.NewRecorder()
	httpbreaker.MetricsHandler(metrics).ServeHTTP(mrr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mrr.Code != http.StatusOK || !strings.Contains(mrr.Body.String(), `data_breaker_state{breaker="api-endpoint"} 1`) {
		t.Fatalf("unexpected metrics response: code=%d body=\n%s", mrr.Code, mrr.Body.String())
	}

	// 4. Without cache or fallback, middleware returns 503 with lineage headers.
	noCacheDB := breaker.MustNew(breaker.Config[httpbreaker.CachedResponse]{Name: "no-cache", MaxFailures: 1}, nil)
	noCacheMW, _ := httpbreaker.Middleware(noCacheDB, httpbreaker.MiddlewareOptions{})
	errHandler := noCacheMW(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	rr = httptest.NewRecorder()
	errHandler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/data", nil))
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get(httpbreaker.HeaderSource) != "NONE" {
		t.Fatalf("expected 503 NONE, got code=%d headers=%v", rr.Code, rr.Header())
	}
}
