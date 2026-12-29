package redisstore_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	redisstore "github.com/jeremiasgehm/data-breaker-sdk/adapters/redis"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

type customerRecord struct {
	ID    string `json:"id"`
	Score int    `json:"score"`
}

func TestDistributedMultiPodCircuitBreakerAndCache(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()

	storage, err := redisstore.NewStorage(client, redisstore.Options{
		KeyPrefix: "test:state:",
		StateTTL:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}

	cache, err := redisstore.NewCache[customerRecord](client, redisstore.CacheOptions{
		KeyPrefix: "test:cache:",
		TTL:       time.Hour,
	})
	if err != nil {
		t.Fatalf("NewCache: %v", err)
	}

	var mu sync.Mutex
	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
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

	// Simulate two separate Kubernetes pods sharing the same Redis state & cache.
	cfg := breaker.Config[customerRecord]{
		Name:                "crm-api",
		MaxFailures:         2,
		RecoveryTimeout:     10 * time.Second,
		HalfOpenMaxRequests: 1,
		Cache:               cache,
		MaxStaleness:        30 * time.Minute,
		Clock:               clock,
	}
	podA := breaker.MustNew(cfg, storage)
	podB := breaker.MustNew(cfg, storage)

	ctx := context.Background()

	// 1. Pod A fetches fresh live data -> stored in shared RedisCache.
	res, err := podA.Execute(ctx, func(context.Context) (customerRecord, error) {
		return customerRecord{ID: "cust-1", Score: 92}, nil
	}, nil)
	if err != nil || res.Source != breaker.SourceLive || res.Value.Score != 92 {
		t.Fatalf("Pod A live call failed: res=%+v err=%v", res, err)
	}

	// 2. Pod A records failure #1, Pod B records failure #2 -> shared circuit opens globally.
	advance(1 * time.Minute)
	failFn := func(context.Context) (customerRecord, error) {
		return customerRecord{}, errors.New("upstream 502")
	}

	resA, err := podA.Execute(ctx, failFn, nil)
	if err != nil || resA.Source != breaker.SourceCache || !resA.IsStale {
		t.Fatalf("Pod A expected stale cache fallback, got res=%+v err=%v", resA, err)
	}

	resB, err := podB.Execute(ctx, failFn, nil)
	if err != nil || resB.Source != breaker.SourceCache || resB.Value.ID != "cust-1" {
		t.Fatalf("Pod B expected shared stale cache from Pod A, got res=%+v err=%v", resB, err)
	}

	// 3. Both pods now observe OPEN state.
	if st, _ := podA.State(ctx); st != breaker.StateOpen {
		t.Fatalf("Pod A expected OPEN, got %s", st)
	}
	if st, _ := podB.State(ctx); st != breaker.StateOpen {
		t.Fatalf("Pod B expected OPEN, got %s", st)
	}

	// 4. Advance past RecoveryTimeout: concurrent probes from Pod A and Pod B must allow only 1 probe via Lua CAS!
	advance(15 * time.Second)
	gate := make(chan struct{})
	probeEntered := make(chan struct{}, 2)
	var liveCalls atomic.Int32
	var rejected atomic.Int32

	var wg sync.WaitGroup
	for _, pod := range []*breaker.DataBreaker[customerRecord]{podA, podB, podA, podB} {
		wg.Add(1)
		go func(b *breaker.DataBreaker[customerRecord]) {
			defer wg.Done()
			r, _ := b.Execute(ctx, func(context.Context) (customerRecord, error) {
				liveCalls.Add(1)
				probeEntered <- struct{}{}
				<-gate
				return customerRecord{ID: "cust-1", Score: 97}, nil
			}, nil)
			if errors.Is(r.OriginErr, breaker.ErrTooManyRequests) {
				rejected.Add(1)
			}
		}(pod)
	}

	select {
	case <-probeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for distributed half-open probe")
	}
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := liveCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 distributed half-open probe across pods, got %d", got)
	}
	if got := rejected.Load(); got != 3 {
		t.Fatalf("expected 3 pods/workers rejected with ErrTooManyRequests, got %d", got)
	}
	if st, _ := podB.State(ctx); st != breaker.StateClosed {
		t.Fatalf("expected shared circuit CLOSED after successful probe, got %s", st)
	}
}

func TestRedisStorageConcurrentCASUpdates(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()

	storage, err := redisstore.NewStorage(client, redisstore.Options{MaxRetries: 64})
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}

	const goroutines = 20
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_, uErr := storage.Update(context.Background(), "cas-key", func(cur breaker.Snapshot) (breaker.Snapshot, error) {
				cur.TotalRequests++
				return cur, nil
			})
			if uErr != nil {
				t.Errorf("concurrent Update failed: %v", uErr)
			}
		}()
	}
	wg.Wait()

	snap, err := storage.Get(context.Background(), "cas-key")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if snap.TotalRequests != goroutines {
		t.Fatalf("expected %d atomic increments without lost updates, got %d", goroutines, snap.TotalRequests)
	}
}
