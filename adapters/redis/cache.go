package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

// CacheOptions configures RedisCache.
type CacheOptions struct {
	// KeyPrefix namespaces Redis cache keys (defaults to "data-breaker:cache:").
	KeyPrefix string

	// TTL sets Redis key expiration (0 keeps keys without Redis eviction, relying on Config.MaxStaleness).
	TTL time.Duration
}

// RedisCache implements breaker.CacheStore[T] backed by Redis for shared stale-data fallback
// across distributed workers.
type RedisCache[T any] struct {
	client    redis.UniversalClient
	keyPrefix string
	ttl       time.Duration
}

// NewCache creates a Redis-backed breaker.CacheStore[T].
func NewCache[T any](client redis.UniversalClient, opts CacheOptions) (*RedisCache[T], error) {
	if client == nil {
		return nil, errors.New("redisstore: redis client must not be nil")
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = "data-breaker:cache:"
	}
	return &RedisCache[T]{
		client:    client,
		keyPrefix: prefix,
		ttl:       opts.TTL,
	}, nil
}

func (c *RedisCache[T]) Save(ctx context.Context, key string, entry breaker.CacheEntry[T]) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("redisstore: marshal cache entry: %w", err)
	}
	if err := c.client.Set(ctx, c.keyPrefix+key, payload, c.ttl).Err(); err != nil {
		return fmt.Errorf("redisstore: set cache entry: %w", err)
	}
	return nil
}

func (c *RedisCache[T]) Load(ctx context.Context, key string) (breaker.CacheEntry[T], error) {
	raw, err := c.client.Get(ctx, c.keyPrefix+key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return breaker.CacheEntry[T]{}, breaker.ErrCacheMiss
		}
		return breaker.CacheEntry[T]{}, fmt.Errorf("redisstore: get cache entry: %w", err)
	}

	var entry breaker.CacheEntry[T]
	if err := json.Unmarshal(raw, &entry); err != nil {
		return breaker.CacheEntry[T]{}, fmt.Errorf("redisstore: unmarshal cache entry: %w", err)
	}
	return entry, nil
}
