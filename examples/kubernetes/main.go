package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	httpbreaker "github.com/jeremiasgehm/data-breaker-sdk/adapters/http"
	"github.com/jeremiasgehm/data-breaker-sdk/adapters/objectstore"
	redisstore "github.com/jeremiasgehm/data-breaker-sdk/adapters/redis"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")
	upstreamURL := envOrDefault("UPSTREAM_URL", "https://api.example.com/v1/metrics")
	redisAddr := os.Getenv("REDIS_ADDR")
	s3Bucket := os.Getenv("S3_BUCKET")

	// 1. State storage: Redis (distributed across K8s replicas) or Memory fallback for local dev.
	var storage breaker.Storage = breaker.NewMemoryStorage()
	var rdb *redis.Client
	if redisAddr != "" {
		rdb = redis.NewClient(&redis.Options{Addr: redisAddr})
		defer func() { _ = rdb.Close() }()

		rs, err := redisstore.NewStorage(rdb, redisstore.Options{
			KeyPrefix: "k8s-pipeline:state:",
			StateTTL:  24 * time.Hour,
		})
		if err != nil {
			logger.Error("failed to initialize redis storage", slog.Any("error", err))
			os.Exit(1)
		}
		storage = rs
		logger.Info("using distributed Redis storage", slog.String("redis_addr", redisAddr))
	}

	// 2. Stale-data Cache: S3/MinIO BucketCache -> RedisCache -> MemoryCache.
	var cache breaker.CacheStore[httpbreaker.CachedResponse]
	switch {
	case s3Bucket != "":
		s3Client, err := objectstore.NewS3Client(objectstore.S3Config{
			Endpoint:        os.Getenv("S3_ENDPOINT"),
			Region:          envOrDefault("S3_REGION", "us-east-1"),
			AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		})
		if err != nil {
			logger.Error("failed to initialize s3 client", slog.Any("error", err))
			os.Exit(1)
		}
		bc, err := objectstore.NewBucketCache[httpbreaker.CachedResponse](s3Client, objectstore.BucketOptions{
			Bucket:    s3Bucket,
			KeyPrefix: "k8s-pipeline/snapshots/",
		})
		if err != nil {
			logger.Error("failed to initialize bucket cache", slog.Any("error", err))
			os.Exit(1)
		}
		cache = bc
		logger.Info("using S3/objectstore stale cache", slog.String("bucket", s3Bucket))

	case rdb != nil:
		rc, err := redisstore.NewCache[httpbreaker.CachedResponse](rdb, redisstore.CacheOptions{
			KeyPrefix: "k8s-pipeline:cache:",
			TTL:       time.Hour,
		})
		if err != nil {
			logger.Error("failed to initialize redis cache", slog.Any("error", err))
			os.Exit(1)
		}
		cache = rc
		logger.Info("using distributed Redis stale cache")

	default:
		cache = breaker.NewMemoryCache[httpbreaker.CachedResponse]()
		logger.Info("using in-memory stale cache")
	}

	// 3. Observability: structured JSON logs + lock-free Prometheus metrics.
	metricsObs := breaker.NewMetricsObserver("upstream-data-api")
	observer := breaker.NewMultiObserver(breaker.NewSlogObserver(logger), metricsObs)

	// 4. DataBreaker with Time-Based Sliding Window + JSON Data Quality Gate.
	db := breaker.MustNew(breaker.Config[httpbreaker.CachedResponse]{
		Name:                     "upstream-data-api",
		WindowType:               breaker.WindowTypeTime,
		WindowDuration:           60 * time.Second,
		MinimumRequests:          5,
		FailureRateThreshold:     0.5,
		RecoveryTimeout:          20 * time.Second,
		HalfOpenMaxRequests:      1,
		HalfOpenSuccessThreshold: 2,
		ActionTimeout:            5 * time.Second,
		Cache:                    cache,
		MaxStaleness:             30 * time.Minute,
		Observer:                 observer,
		Validator: func(_ context.Context, resp httpbreaker.CachedResponse) error {
			if len(resp.Body) == 0 {
				return errors.New("empty response body from upstream data API")
			}
			if !json.Valid(resp.Body) {
				return errors.New("upstream payload is not valid JSON")
			}
			return nil
		},
	}, storage)

	transport, err := httpbreaker.NewTransport(db, httpbreaker.TransportOptions{})
	if err != nil {
		logger.Error("failed to initialize httpbreaker transport", slog.Any("error", err))
		os.Exit(1)
	}
	httpClient := &http.Client{Transport: transport}

	// 5. HTTP routes: /ingest, /metrics, /healthz, /readyz.
	mux := http.NewServeMux()
	mux.Handle("/metrics", httpbreaker.MetricsHandler(metricsObs))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if rdb != nil {
			if err := rdb.Ping(r.Context()).Err(); err != nil {
				http.Error(w, "redis not ready", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})
	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, upstreamURL, nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			http.Error(w, "upstream degraded with no cache available: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		defer func() { _ = resp.Body.Close() }()

		for _, h := range []string{
			"Content-Type",
			httpbreaker.HeaderSource,
			httpbreaker.HeaderStale,
			httpbreaker.HeaderState,
			httpbreaker.HeaderCacheAge,
		} {
			if val := resp.Header.Get(h); val != "" {
				w.Header().Set(h, val)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("starting kubernetes data-breaker worker", slog.String("addr", listenAddr), slog.String("upstream", upstreamURL))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", slog.Any("error", err))
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down gracefully")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
