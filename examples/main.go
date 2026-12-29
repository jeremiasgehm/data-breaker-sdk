package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

// NPSBatch represents a typed payload ingested by a data pipeline.
type NPSBatch struct {
	Score   int    `json:"score"`
	Records int    `json:"records"`
	Status  string `json:"status"`
}

func main() {
	ctx := context.Background()

	// 1. Structured logging (stdlib log/slog) + lock-free Prometheus metrics observer.
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	metrics := breaker.NewMetricsObserver("nps-ingestion")
	observer := breaker.NewMultiObserver(breaker.NewSlogObserver(logger), metrics)

	// 2. Atomic file cache for stale-data continuity when the upstream source degrades.
	cacheDir, err := os.MkdirTemp("", "data-breaker-example-*")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(cacheDir) }()

	cache := breaker.NewFileCache[NPSBatch](cacheDir)

	// 3. Configure a type-safe DataBreaker with Data Quality Gate and MaxStaleness TTL.
	db := breaker.MustNew(breaker.Config[NPSBatch]{
		Name:                     "nps-ingestion",
		MaxFailures:              2,
		RecoveryTimeout:          2 * time.Second,
		HalfOpenMaxRequests:      1,
		HalfOpenSuccessThreshold: 1,
		ActionTimeout:            1 * time.Second,
		Cache:                    cache,
		MaxStaleness:             15 * time.Minute,
		Observer:                 observer,
		Validator: func(_ context.Context, batch NPSBatch) error {
			if batch.Records <= 0 {
				return errors.New("empty dataset returned by upstream API")
			}
			if batch.Score < 0 || batch.Score > 100 {
				return fmt.Errorf("score %d outside valid range [0,100]", batch.Score)
			}
			return nil
		},
	}, breaker.NewMemoryStorage())

	// Custom emergency fallback used only if both live source and stale cache are unavailable.
	fallback := func(_ context.Context, cause error) (NPSBatch, error) {
		return NPSBatch{Score: 0, Records: 0, Status: "degraded"}, nil
	}

	// Step A: Healthy live fetch (populates stale cache automatically).
	res, err := db.Execute(ctx, func(context.Context) (NPSBatch, error) {
		return NPSBatch{Score: 85, Records: 1200, Status: "active"}, nil
	}, fallback)
	printResult("1. Live healthy fetch", res, err)

	// Step B: Silent data failure (API returns HTTP 200 with 0 records) -> caught by Validator!
	// Serves stale cache without overwriting the last known good dataset.
	res, err = db.Execute(ctx, func(context.Context) (NPSBatch, error) {
		return NPSBatch{Score: 85, Records: 0, Status: "active"}, nil
	}, fallback)
	printResult("2. Silent data quality failure", res, err)

	// Step C: Upstream outage -> trips circuit to OPEN and continues serving stale cache.
	res, err = db.Execute(ctx, func(context.Context) (NPSBatch, error) {
		return NPSBatch{}, errors.New("upstream 503 service unavailable")
	}, fallback)
	printResult("3. Upstream outage (trips OPEN)", res, err)

	// Step D: Circuit is OPEN -> fast-fails without calling upstream and serves stale cache.
	res, err = db.Execute(ctx, func(context.Context) (NPSBatch, error) {
		panic("should not be called while circuit is OPEN")
	}, fallback)
	printResult("4. Short-circuited (OPEN)", res, err)

	fmt.Println("\n--- Prometheus Metrics Exposition ---")
	fmt.Print(metrics.PrometheusText())
}

func printResult(step string, res breaker.Result[NPSBatch], err error) {
	if err != nil {
		fmt.Printf("[%s] FAILED: err=%v state=%s\n", step, err, res.State)
		return
	}
	fmt.Printf("[%s] source=%s is_stale=%v age=%s state=%s value=%+v origin_err=%v\n",
		step, res.Source, res.IsStale, res.Age.Round(time.Millisecond), res.State, res.Value, res.OriginErr)
}
