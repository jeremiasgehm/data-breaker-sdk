package objectstore_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremiasgehm/data-breaker-sdk/adapters/objectstore"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

type warehouseBatch struct {
	Table string `json:"table"`
	Rows  int    `json:"rows"`
}

func TestS3ClientSigV4AndBucketCacheIntegration(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)
	var lastAuthHeader string
	var lastSecurityToken string

	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		lastAuthHeader = r.Header.Get("Authorization")
		lastSecurityToken = r.Header.Get("X-Amz-Security-Token")

		switch r.Method {
		case http.MethodPut:
			data, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = data
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s3Server.Close()

	now := time.Date(2026, 12, 29, 18, 0, 0, 0, time.UTC)
	s3Client, err := objectstore.NewS3Client(objectstore.S3Config{
		Endpoint:        s3Server.URL,
		Region:          "sa-east-1",
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "secret-key-example",
		SessionToken:    "sts-token-123",
		HTTPClient:      s3Server.Client(),
		Clock:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}

	cache, err := objectstore.NewBucketCache[warehouseBatch](s3Client, objectstore.BucketOptions{
		Bucket:    "lakehouse-bronze",
		KeyPrefix: "breaker/snapshots/",
	})
	if err != nil {
		t.Fatalf("NewBucketCache: %v", err)
	}

	ctx := context.Background()

	// Missing object must map to breaker.ErrCacheMiss.
	if _, err := cache.Load(ctx, "orders"); !errors.Is(err, breaker.ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss on empty bucket, got %v", err)
	}

	// Integrate with DataBreaker + Data Quality Gate.
	db := breaker.MustNew(breaker.Config[warehouseBatch]{
		Name:            "orders",
		MaxFailures:     1,
		RecoveryTimeout: time.Hour,
		Cache:           cache,
		MaxStaleness:    30 * time.Minute,
		Clock:           func() time.Time { return now },
		Validator: func(_ context.Context, b warehouseBatch) error {
			if b.Rows <= 0 {
				return errors.New("zero rows returned")
			}
			return nil
		},
	}, nil)

	// 1. Live success writes snapshot into S3 with valid SigV4 headers.
	res, err := db.Execute(ctx, func(context.Context) (warehouseBatch, error) {
		return warehouseBatch{Table: "orders", Rows: 4200}, nil
	}, nil)
	if err != nil || res.Source != breaker.SourceLive || res.Value.Rows != 4200 {
		t.Fatalf("live execute failed: res=%+v err=%v", res, err)
	}

	mu.Lock()
	auth := lastAuthHeader
	sts := lastSecurityToken
	_, stored := objects["/lakehouse-bronze/breaker/snapshots/orders.json"]
	mu.Unlock()

	if !stored {
		t.Fatalf("expected object at /lakehouse-bronze/breaker/snapshots/orders.json; objects=%v", objects)
	}
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261229/sa-east-1/s3/aws4_request") {
		t.Fatalf("unexpected SigV4 Authorization header: %q", auth)
	}
	if sts != "sts-token-123" {
		t.Fatalf("expected X-Amz-Security-Token header, got %q", sts)
	}

	// 2. Advance 5m; Data Quality Gate rejects 0-row batch -> serves durable S3 snapshot without overwriting it!
	now = now.Add(5 * time.Minute)
	res, err = db.Execute(ctx, func(context.Context) (warehouseBatch, error) {
		return warehouseBatch{Table: "orders", Rows: 0}, nil
	}, nil)
	if err != nil || res.Source != breaker.SourceCache || !res.IsStale || res.Value.Rows != 4200 || res.Age != 5*time.Minute {
		t.Fatalf("expected 5m-old S3 stale snapshot with 4200 rows, got res=%+v err=%v", res, err)
	}
}

func TestGCSClientAndBucketCacheIntegration(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)
	var lastBearer string

	gcsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		lastBearer = r.Header.Get("Authorization")

		switch {
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/"):
			name := r.URL.Query().Get("name")
			data, _ := io.ReadAll(r.Body)
			objects[name] = data
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"name":"` + name + `"}`))

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/storage/v1/b/"):
			// Path format: /storage/v1/b/{bucket}/o/{object}
			parts := strings.SplitN(r.URL.Path, "/o/", 2)
			if len(parts) != 2 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, ok := objects[parts[1]]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsServer.Close()

	gcsClient := objectstore.NewGCSClient(objectstore.GCSConfig{
		Endpoint:   gcsServer.URL,
		HTTPClient: gcsServer.Client(),
		TokenSource: func(context.Context) (string, error) {
			return "ya29.fake-gcp-token", nil
		},
	})

	cache, err := objectstore.NewBucketCache[warehouseBatch](gcsClient, objectstore.BucketOptions{
		Bucket:    "gcp-lakehouse-silver",
		KeyPrefix: "snapshots/",
	})
	if err != nil {
		t.Fatalf("NewBucketCache: %v", err)
	}

	ctx := context.Background()
	if _, err := cache.Load(ctx, "customers"); !errors.Is(err, breaker.ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss on empty GCS bucket, got %v", err)
	}

	db := breaker.MustNew(breaker.Config[warehouseBatch]{
		Name:        "customers",
		MaxFailures: 1,
		Cache:       cache,
	}, nil)

	// 1. Live write to GCS.
	_, err = db.Execute(ctx, func(context.Context) (warehouseBatch, error) {
		return warehouseBatch{Table: "customers", Rows: 980}, nil
	}, nil)
	if err != nil {
		t.Fatalf("GCS live write failed: %v", err)
	}

	// 2. Outage serves stale snapshot from GCS with Bearer auth.
	res, err := db.Execute(ctx, func(context.Context) (warehouseBatch, error) {
		return warehouseBatch{}, errors.New("upstream unavailable")
	}, nil)
	if err != nil || res.Source != breaker.SourceCache || res.Value.Rows != 980 {
		t.Fatalf("expected GCS stale fallback with 980 rows, got res=%+v err=%v", res, err)
	}

	mu.Lock()
	bearer := lastBearer
	mu.Unlock()
	if bearer != "Bearer ya29.fake-gcp-token" {
		t.Fatalf("expected Bearer auth header, got %q", bearer)
	}
}
