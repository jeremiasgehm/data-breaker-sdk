package objectstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

// ErrObjectNotFound is returned by an ObjectClient when the requested object does not exist.
var ErrObjectNotFound = errors.New("objectstore: object not found")

// ObjectClient abstracts minimal object-storage operations so BucketCache works with the
// built-in zero-dependency S3Client and GCSClient, or any custom AWS/GCP/Azure SDK wrapper.
type ObjectClient interface {
	PutObject(ctx context.Context, bucket, key string, data []byte, contentType string) error
	GetObject(ctx context.Context, bucket, key string) ([]byte, error)
}

// BucketOptions configures BucketCache.
type BucketOptions struct {
	// Bucket is the target S3/GCS/MinIO bucket name (required).
	Bucket string

	// KeyPrefix optionally namespaces snapshot objects (defaults to "data-breaker/cache/").
	KeyPrefix string
}

// BucketCache implements breaker.CacheStore[T] backed by cloud object storage (S3, MinIO, R2, GCS).
// Object storage provides durable, atomic-overwrite snapshots ideal for batch/streaming Lakehouse pipelines.
type BucketCache[T any] struct {
	client    ObjectClient
	bucket    string
	keyPrefix string
}

// NewBucketCache creates a generic object-storage CacheStore[T].
func NewBucketCache[T any](client ObjectClient, opts BucketOptions) (*BucketCache[T], error) {
	if client == nil {
		return nil, errors.New("objectstore: client must not be nil")
	}
	if strings.TrimSpace(opts.Bucket) == "" {
		return nil, errors.New("objectstore: bucket must not be empty")
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = "data-breaker/cache/"
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return &BucketCache[T]{
		client:    client,
		bucket:    opts.Bucket,
		keyPrefix: prefix,
	}, nil
}

func (c *BucketCache[T]) objectKey(key string) string {
	clean := strings.TrimLeft(key, "/")
	if clean == "" {
		clean = "default"
	}
	return c.keyPrefix + clean + ".json"
}

// Save encodes entry as JSON and stores it as an object in the configured bucket.
func (c *BucketCache[T]) Save(ctx context.Context, key string, entry breaker.CacheEntry[T]) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("objectstore: marshal cache entry: %w", err)
	}
	if err := c.client.PutObject(ctx, c.bucket, c.objectKey(key), payload, "application/json"); err != nil {
		return fmt.Errorf("objectstore: put cache entry: %w", err)
	}
	return nil
}

// Load retrieves and decodes the cached JSON snapshot from object storage.
func (c *BucketCache[T]) Load(ctx context.Context, key string) (breaker.CacheEntry[T], error) {
	raw, err := c.client.GetObject(ctx, c.bucket, c.objectKey(key))
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return breaker.CacheEntry[T]{}, breaker.ErrCacheMiss
		}
		return breaker.CacheEntry[T]{}, fmt.Errorf("objectstore: get cache entry: %w", err)
	}

	var entry breaker.CacheEntry[T]
	if err := json.Unmarshal(raw, &entry); err != nil {
		return breaker.CacheEntry[T]{}, fmt.Errorf("objectstore: unmarshal cache entry: %w", err)
	}
	return entry, nil
}
