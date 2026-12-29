package breaker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type npsPayload struct {
	Score  int    `json:"score"`
	Status string `json:"status"`
}

func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  breaker.Config[string]
	}{
		{"negative MaxFailures", breaker.Config[string]{MaxFailures: -1}},
		{"negative RecoveryTimeout", breaker.Config[string]{RecoveryTimeout: -time.Second}},
		{"negative HalfOpenMaxRequests", breaker.Config[string]{HalfOpenMaxRequests: -1}},
		{"negative HalfOpenSuccessThreshold", breaker.Config[string]{HalfOpenSuccessThreshold: -1}},
		{"negative ActionTimeout", breaker.Config[string]{ActionTimeout: -time.Second}},
		{"negative MaxStaleness", breaker.Config[string]{MaxStaleness: -time.Second}},
		{"invalid count failure rate", breaker.Config[string]{WindowType: breaker.WindowTypeCount, FailureRateThreshold: 1.5}},
		{"invalid time failure rate", breaker.Config[string]{WindowType: breaker.WindowTypeTime, FailureRateThreshold: -0.2}},
		{"unknown window type", breaker.Config[string]{WindowType: breaker.WindowType(99)}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := breaker.New(tc.cfg, nil)
			if !errors.Is(err, breaker.ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}
}

func TestConsecutiveFailuresLifecycle(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	var transitions []string
	var mu sync.Mutex

	db := breaker.MustNew(breaker.Config[string]{
		Name:                     "orders-api",
		MaxFailures:              2,
		RecoveryTimeout:          10 * time.Second,
		HalfOpenMaxRequests:      1,
		HalfOpenSuccessThreshold: 2,
		Clock:                    clk.Now,
		OnStateChange: func(oldState, newState breaker.State) {
			mu.Lock()
			defer mu.Unlock()
			transitions = append(transitions, oldState.String()+"->"+newState.String())
		},
	}, nil)

	ctx := context.Background()
	errUpstream := errors.New("503 service unavailable")
	failAction := func(context.Context) (string, error) { return "", errUpstream }
	okAction := func(context.Context) (string, error) { return "live-ok", nil }
	fallback := func(_ context.Context, _ error) (string, error) { return "fallback-data", nil }

	// 1st failure: stays CLOSED, serves fallback.
	res, err := db.Execute(ctx, failAction, fallback)
	if err != nil {
		t.Fatalf("expected nil error when fallback succeeds, got %v", err)
	}
	if res.Source != breaker.SourceFallback || !res.IsStale || res.Value != "fallback-data" {
		t.Fatalf("unexpected fallback result: %+v", res)
	}
	if !errors.Is(res.OriginErr, errUpstream) {
		t.Fatalf("expected OriginErr to wrap upstream error, got %v", res.OriginErr)
	}
	if st, _ := db.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected CLOSED after 1 failure, got %s", st)
	}

	// 2nd failure: opens circuit.
	_, err = db.Execute(ctx, failAction, nil)
	if !errors.Is(err, errUpstream) {
		t.Fatalf("expected upstream error without fallback, got %v", err)
	}
	if st, _ := db.State(ctx); st != breaker.StateOpen {
		t.Fatalf("expected OPEN after 2 failures, got %s", st)
	}

	// While OPEN before RecoveryTimeout: action must NOT be called.
	called := false
	_, err = db.Execute(ctx, func(context.Context) (string, error) {
		called = true
		return "should-not-run", nil
	}, nil)
	if called {
		t.Fatal("action was invoked while circuit was OPEN")
	}
	if !errors.Is(err, breaker.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Advance past RecoveryTimeout -> HALF-OPEN. First probe succeeds (1/2 needed).
	clk.Advance(11 * time.Second)
	res, err = db.Execute(ctx, okAction, nil)
	if err != nil || res.Source != breaker.SourceLive || res.IsStale {
		t.Fatalf("expected live success in half-open, got res=%+v err=%v", res, err)
	}
	if st, _ := db.State(ctx); st != breaker.StateHalfOpen {
		t.Fatalf("expected HALF-OPEN after 1/2 successes, got %s", st)
	}

	// Second probe succeeds (2/2) -> transitions to CLOSED.
	res, err = db.Execute(ctx, okAction, nil)
	if err != nil || res.Value != "live-ok" {
		t.Fatalf("expected live success, got res=%+v err=%v", res, err)
	}
	if st, _ := db.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected CLOSED after 2/2 half-open successes, got %s", st)
	}

	// Verify transition history.
	want := []string{"CLOSED->OPEN", "OPEN->HALF-OPEN", "HALF-OPEN->CLOSED"}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(transitions, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected transitions: got %v, want %v", transitions, want)
	}
}

func TestHalfOpenPreventsThunderingHerd(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	db := breaker.MustNew(breaker.Config[string]{
		Name:                "herd-test",
		MaxFailures:         1,
		RecoveryTimeout:     5 * time.Second,
		HalfOpenMaxRequests: 2,
		Clock:               clk.Now,
	}, nil)

	ctx := context.Background()
	_, _ = db.Execute(ctx, func(context.Context) (string, error) {
		return "", errors.New("boom")
	}, nil)

	clk.Advance(6 * time.Second)

	const workers = 12
	gate := make(chan struct{})
	started := make(chan struct{}, workers)
	var inAction atomic.Int32
	var rejected atomic.Int32

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			_, err := db.Execute(ctx, func(context.Context) (string, error) {
				inAction.Add(1)
				started <- struct{}{}
				<-gate
				return "ok", nil
			}, nil)
			if errors.Is(err, breaker.ErrTooManyRequests) {
				rejected.Add(1)
			}
		}()
	}

	// Wait for the 2 allowed probes to enter action.
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for half-open probes")
		}
	}

	// Give the remaining workers time to hit the half-open admission limit.
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := inAction.Load(); got != 2 {
		t.Fatalf("expected exactly 2 half-open probe executions, got %d", got)
	}
	if got := rejected.Load(); got != workers-2 {
		t.Fatalf("expected %d ErrTooManyRequests rejections, got %d", workers-2, got)
	}
}

func TestCountBasedSlidingWindow(t *testing.T) {
	db := breaker.MustNew(breaker.Config[int]{
		Name:                 "count-window",
		WindowType:           breaker.WindowTypeCount,
		WindowSize:           4,
		MinimumRequests:      4,
		FailureRateThreshold: 0.5,
	}, nil)

	ctx := context.Background()
	okFn := func(context.Context) (int, error) { return 1, nil }
	failFn := func(context.Context) (int, error) { return 0, errors.New("err") }

	// 3 successes, 1 failure -> 25% failure rate -> stays CLOSED.
	for i := 0; i < 3; i++ {
		_, _ = db.Execute(ctx, okFn, nil)
	}
	_, _ = db.Execute(ctx, failFn, nil)
	if st, _ := db.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected CLOSED at 25%% failure rate, got %s", st)
	}

	// Another failure -> window is [ok, ok, fail, fail] = 50% -> trips OPEN.
	_, _ = db.Execute(ctx, failFn, nil)
	if st, _ := db.State(ctx); st != breaker.StateOpen {
		t.Fatalf("expected OPEN at 50%% failure rate, got %s", st)
	}
}

func TestTimeBasedSlidingWindow(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	db := breaker.MustNew(breaker.Config[int]{
		Name:                 "time-window",
		WindowType:           breaker.WindowTypeTime,
		WindowDuration:       10 * time.Second,
		MinimumRequests:      4,
		FailureRateThreshold: 0.5,
		Clock:                clk.Now,
	}, nil)

	ctx := context.Background()
	okFn := func(context.Context) (int, error) { return 1, nil }
	failFn := func(context.Context) (int, error) { return 0, errors.New("err") }

	// At t=0: 2 failures (below MinimumRequests=4 -> stays CLOSED).
	_, _ = db.Execute(ctx, failFn, nil)
	_, _ = db.Execute(ctx, failFn, nil)

	// Advance 15s so the initial 2 failures expire outside the 10s window.
	clk.Advance(15 * time.Second)

	// Record 3 successes + 1 failure -> 25% rate -> stays CLOSED.
	for i := 0; i < 3; i++ {
		_, _ = db.Execute(ctx, okFn, nil)
	}
	_, _ = db.Execute(ctx, failFn, nil)
	if st, _ := db.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected CLOSED after old failures expired, got %s", st)
	}

	// Add 2 more failures within same window -> 3/6 = 50% -> trips OPEN.
	_, _ = db.Execute(ctx, failFn, nil)
	_, _ = db.Execute(ctx, failFn, nil)
	if st, _ := db.State(ctx); st != breaker.StateOpen {
		t.Fatalf("expected OPEN at 50%% failure rate in time window, got %s", st)
	}
}

func TestTimeoutTripsCircuitAndCancelDoesNot(t *testing.T) {
	metrics := breaker.NewMetricsObserver("timeout-test")
	db := breaker.MustNew(breaker.Config[string]{
		Name:          "timeout-test",
		MaxFailures:   2,
		ActionTimeout: 25 * time.Millisecond,
		Observer:      metrics,
	}, nil)

	// Client-canceled context must NOT trip circuit.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := db.Execute(canceledCtx, func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if snap, _ := db.Snapshot(context.Background()); snap.ConsecutiveFailures != 0 {
		t.Fatalf("expected 0 failures after client cancel, got %d", snap.ConsecutiveFailures)
	}

	// Slow action ignoring ctx must be cut short by ActionTimeout and trip the circuit after 2 timeouts.
	slowAction := func(context.Context) (string, error) {
		time.Sleep(150 * time.Millisecond)
		return "too-late", nil
	}
	for i := 0; i < 2; i++ {
		_, err := db.Execute(context.Background(), slowAction, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded on attempt %d, got %v", i+1, err)
		}
	}
	if st, _ := db.State(context.Background()); st != breaker.StateOpen {
		t.Fatalf("expected OPEN after 2 timeouts, got %s", st)
	}
	if got := metrics.Snapshot().Timeouts; got != 2 {
		t.Fatalf("expected 2 timeout metrics, got %d", got)
	}
}

func TestPanicRecovery(t *testing.T) {
	metrics := breaker.NewMetricsObserver("panic-test")
	db := breaker.MustNew(breaker.Config[string]{
		Name:        "panic-test",
		MaxFailures: 1,
		Observer:    metrics,
	}, nil)

	res, err := db.Execute(
		context.Background(),
		func(context.Context) (string, error) {
			panic("unexpected nil pointer in upstream parser")
		},
		func(_ context.Context, originErr error) (string, error) {
			if !errors.Is(originErr, breaker.ErrPanic) {
				return "", errors.New("expected ErrPanic")
			}
			return "safe-fallback", nil
		},
	)
	if err != nil || res.Value != "safe-fallback" || res.Source != breaker.SourceFallback {
		t.Fatalf("expected safe fallback on panic, got res=%+v err=%v", res, err)
	}
	if st, _ := db.State(context.Background()); st != breaker.StateOpen {
		t.Fatalf("expected OPEN after panic, got %s", st)
	}
	if metrics.Snapshot().Panics != 1 {
		t.Fatalf("expected 1 panic recorded, got %d", metrics.Snapshot().Panics)
	}
}

func TestDataQualityGateAndStaleCacheFreshness(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	cacheDir := t.TempDir()
	fileCache := breaker.NewFileCache[npsPayload](cacheDir)
	metrics := breaker.NewMetricsObserver("nps-pipeline")

	errInvalidScore := errors.New("score out of valid range [0, 100]")

	db := breaker.MustNew(breaker.Config[npsPayload]{
		Name:            "nps-pipeline",
		MaxFailures:     2,
		RecoveryTimeout: 10 * time.Minute,
		Cache:           fileCache,
		MaxStaleness:    5 * time.Minute,
		Clock:           clk.Now,
		Observer:        metrics,
		Validator: func(_ context.Context, p npsPayload) error {
			if p.Score < 0 || p.Score > 100 {
				return errInvalidScore
			}
			if p.Status == "" {
				return errors.New("missing status field")
			}
			return nil
		},
	}, nil)

	ctx := context.Background()

	// 1. Valid live execution populates FileCache.
	res, err := db.Execute(ctx, func(context.Context) (npsPayload, error) {
		return npsPayload{Score: 88, Status: "active"}, nil
	}, nil)
	if err != nil || res.Source != breaker.SourceLive || res.IsStale || res.Value.Score != 88 {
		t.Fatalf("unexpected live result: res=%+v err=%v", res, err)
	}

	// Verify cache file was written cleanly on disk.
	if _, statErr := os.Stat(filepath.Join(cacheDir, "nps-pipeline.json")); statErr != nil {
		t.Fatalf("expected cache file on disk: %v", statErr)
	}

	// 2. Advance 2 minutes; API returns HTTP 200 with corrupt payload (score = -50).
	// Data Quality Gate must reject it, NOT overwrite the good cache, and serve stale data!
	clk.Advance(2 * time.Minute)
	res, err = db.Execute(ctx, func(context.Context) (npsPayload, error) {
		return npsPayload{Score: -50, Status: "active"}, nil
	}, nil)
	if err != nil {
		t.Fatalf("expected nil error when stale cache satisfies fallback, got %v", err)
	}
	if res.Source != breaker.SourceCache || !res.IsStale || res.Value.Score != 88 {
		t.Fatalf("expected stale cache payload with score 88, got %+v", res)
	}
	if res.Age != 2*time.Minute {
		t.Fatalf("expected Age=2m, got %v", res.Age)
	}
	if !errors.Is(res.OriginErr, breaker.ErrDataQuality) || !errors.Is(res.OriginErr, errInvalidScore) {
		t.Fatalf("expected OriginErr to match ErrDataQuality and cause, got %v", res.OriginErr)
	}

	// 3. Second data quality failure opens the circuit.
	_, err = db.Execute(ctx, func(context.Context) (npsPayload, error) {
		return npsPayload{Score: 99, Status: ""}, nil
	}, nil)
	if err != nil {
		t.Fatalf("expected stale cache fallback, got %v", err)
	}
	if st, _ := db.State(ctx); st != breaker.StateOpen {
		t.Fatalf("expected circuit OPEN after 2 data quality failures, got %s", st)
	}

	// 4. Advance past MaxStaleness (total age = 6m > 5m): cache must be rejected with ErrCacheStale.
	clk.Advance(4 * time.Minute)
	res, err = db.Execute(ctx, func(context.Context) (npsPayload, error) {
		return npsPayload{Score: 95, Status: "active"}, nil
	}, nil)
	if !errors.Is(err, breaker.ErrCircuitOpen) || !errors.Is(err, breaker.ErrCacheStale) {
		t.Fatalf("expected ErrCircuitOpen + ErrCacheStale when cache expired, got res=%+v err=%v", res, err)
	}

	// 5. With custom fallback when cache is too stale, custom fallback takes over.
	res, err = db.Execute(ctx,
		func(context.Context) (npsPayload, error) { return npsPayload{}, nil },
		func(context.Context, error) (npsPayload, error) {
			return npsPayload{Score: 0, Status: "degraded"}, nil
		},
	)
	if err != nil || res.Source != breaker.SourceFallback || res.Value.Status != "degraded" {
		t.Fatalf("expected custom fallback when cache expired, got res=%+v err=%v", res, err)
	}

	snap := metrics.Snapshot()
	if snap.ValidationFailures != 2 || snap.CacheHits != 2 || snap.FallbackHits != 1 {
		t.Fatalf("unexpected metrics snapshot: %+v", snap)
	}
}

func TestOperatorForceOpenAndReset(t *testing.T) {
	db := breaker.MustNew(breaker.Config[string]{Name: "ops-control"}, nil)
	ctx := context.Background()

	if err := db.ForceOpen(ctx); err != nil {
		t.Fatalf("ForceOpen failed: %v", err)
	}
	if st, _ := db.State(ctx); st != breaker.StateOpen {
		t.Fatalf("expected OPEN after ForceOpen, got %s", st)
	}

	if err := db.Reset(ctx); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if st, _ := db.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected CLOSED after Reset, got %s", st)
	}
}

func TestStateJSONAndObservabilityOutputs(t *testing.T) {
	for _, st := range []breaker.State{breaker.StateClosed, breaker.StateOpen, breaker.StateHalfOpen} {
		raw, err := json.Marshal(st)
		if err != nil {
			t.Fatalf("marshal %s: %v", st, err)
		}
		var decoded breaker.State
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("unmarshal %s: %v", string(raw), err)
		}
		if decoded != st {
			t.Fatalf("roundtrip mismatch: got %s, want %s", decoded, st)
		}
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	metrics := breaker.NewMetricsObserver("crm-sync")

	db := breaker.MustNew(breaker.Config[string]{
		Name:        "crm-sync",
		MaxFailures: 1,
		Observer:    breaker.NewMultiObserver(breaker.NewSlogObserver(logger), metrics),
	}, nil)

	_, _ = db.Execute(context.Background(), func(context.Context) (string, error) {
		return "", errors.New("connection refused")
	}, nil)

	if !strings.Contains(logBuf.String(), "circuit breaker state changed") {
		t.Fatalf("expected slog output to record state change, got: %s", logBuf.String())
	}
	prom := metrics.PrometheusText()
	if !strings.Contains(prom, `data_breaker_state{breaker="crm-sync"} 1`) {
		t.Fatalf("expected Prometheus state gauge = 1 (OPEN), got:\n%s", prom)
	}
}

func TestHighConcurrencyRaceSafety(t *testing.T) {
	memCache := breaker.NewMemoryCache[int]()
	db := breaker.MustNew(breaker.Config[int]{
		Name:                 "stress",
		WindowType:           breaker.WindowTypeCount,
		WindowSize:           20,
		MinimumRequests:      10,
		FailureRateThreshold: 0.6,
		RecoveryTimeout:      15 * time.Millisecond,
		HalfOpenMaxRequests:  3,
		Cache:                memCache,
		Observer:             breaker.NewMetricsObserver("stress"),
	}, nil)

	ctx := context.Background()
	var wg sync.WaitGroup
	const goroutines = 40
	const iters = 25

	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				_, _ = db.Execute(ctx, func(context.Context) (int, error) {
					if (id+i)%3 == 0 {
						return 0, errors.New("transient error")
					}
					return id*100 + i, nil
				}, func(context.Context, error) (int, error) {
					return -1, nil
				})
			}
		}(g)
	}
	wg.Wait()
}

func TestFileCacheConcurrentAtomicWrites(t *testing.T) {
	cache := breaker.NewFileCache[npsPayload](t.TempDir())
	ctx := context.Background()

	if _, err := cache.Load(ctx, "missing"); !errors.Is(err, breaker.ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss, got %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(score int) {
			defer wg.Done()
			_ = cache.Save(ctx, "nps", breaker.CacheEntry[npsPayload]{
				Data:    npsPayload{Score: score, Status: "active"},
				SavedAt: time.Now(),
			})
			_, _ = cache.Load(ctx, "nps")
		}(i)
	}
	wg.Wait()

	entry, err := cache.Load(ctx, "nps")
	if err != nil || entry.Data.Status != "active" {
		t.Fatalf("expected valid atomic JSON after concurrent writes, got entry=%+v err=%v", entry, err)
	}
}

func BenchmarkExecuteClosedSuccess(b *testing.B) {
	db := breaker.MustNew(breaker.Config[int]{Name: "bench-closed"}, nil)
	ctx := context.Background()
	action := func(context.Context) (int, error) { return 42, nil }

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = db.Execute(ctx, action, nil)
	}
}

func BenchmarkExecuteOpenRejected(b *testing.B) {
	db := breaker.MustNew(breaker.Config[int]{Name: "bench-open", RecoveryTimeout: time.Hour}, nil)
	ctx := context.Background()
	_ = db.ForceOpen(ctx)
	action := func(context.Context) (int, error) { return 42, nil }

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = db.Execute(ctx, action, nil)
	}
}
