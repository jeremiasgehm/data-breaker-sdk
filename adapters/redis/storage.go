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

// ErrCASConflict is returned when Update exhausts MaxRetries due to concurrent contention on the same key.
var ErrCASConflict = errors.New("redisstore: exceeded max CAS retries")

// casScript atomically compares the stored version field with ARGV[1] (expected version)
// and updates both version and payload JSON + optional TTL if they match.
// Returns 1 on success, 0 on version conflict.
var casScript = redis.NewScript(`
local current = redis.call("HGET", KEYS[1], "version")
if not current then
	current = "0"
end
if current ~= ARGV[1] then
	return 0
end
redis.call("HSET", KEYS[1], "version", ARGV[2], "snapshot", ARGV[3])
local ttlMs = tonumber(ARGV[4])
if ttlMs and ttlMs > 0 then
	redis.call("PEXPIRE", KEYS[1], ttlMs)
end
return 1
`)

// Options configures RedisStorage.
type Options struct {
	// KeyPrefix namespaces Redis keys (defaults to "data-breaker:state:").
	KeyPrefix string

	// StateTTL optionally expires idle breaker state keys in Redis (defaults to 24h; negative disables TTL).
	StateTTL time.Duration

	// MaxRetries controls optimistic CAS retry attempts under concurrent pod updates (defaults to 16).
	MaxRetries int
}

// RedisStorage implements breaker.Storage using atomic Lua CAS scripts so multiple
// Kubernetes pods / pipeline workers share one consistent circuit breaker state machine.
type RedisStorage struct {
	client     redis.UniversalClient
	keyPrefix  string
	stateTTL   time.Duration
	maxRetries int
}

// NewStorage creates a distributed breaker.Storage backed by Redis/Valkey/Dragonfly.
func NewStorage(client redis.UniversalClient, opts Options) (*RedisStorage, error) {
	if client == nil {
		return nil, errors.New("redisstore: redis client must not be nil")
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = "data-breaker:state:"
	}
	ttl := opts.StateTTL
	if ttl == 0 {
		ttl = 24 * time.Hour
	} else if ttl < 0 {
		ttl = 0
	}
	retries := opts.MaxRetries
	if retries <= 0 {
		retries = 16
	}
	return &RedisStorage{
		client:     client,
		keyPrefix:  prefix,
		stateTTL:   ttl,
		maxRetries: retries,
	}, nil
}

func (s *RedisStorage) redisKey(key string) string {
	return s.keyPrefix + key
}

// Get reads the current Snapshot from Redis, returning StateClosed if no key exists yet.
func (s *RedisStorage) Get(ctx context.Context, key string) (breaker.Snapshot, error) {
	raw, err := s.client.HGet(ctx, s.redisKey(key), "snapshot").Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return breaker.Snapshot{State: breaker.StateClosed}, nil
		}
		return breaker.Snapshot{}, fmt.Errorf("redisstore: get snapshot: %w", err)
	}

	var snap breaker.Snapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		return breaker.Snapshot{}, fmt.Errorf("redisstore: decode snapshot: %w", err)
	}
	return snap, nil
}

// Update performs an atomic optimistic-CAS read-modify-write via Lua script.
func (s *RedisStorage) Update(
	ctx context.Context,
	key string,
	fn func(current breaker.Snapshot) (breaker.Snapshot, error),
) (breaker.Snapshot, error) {
	rKey := s.redisKey(key)

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return breaker.Snapshot{}, err
		}

		current, err := s.Get(ctx, key)
		if err != nil {
			return breaker.Snapshot{}, err
		}

		next, err := fn(current)
		if err != nil {
			return current, err
		}

		expectedVersion := current.Version
		next.Version = expectedVersion + 1

		payload, err := json.Marshal(next)
		if err != nil {
			return breaker.Snapshot{}, fmt.Errorf("redisstore: encode snapshot: %w", err)
		}

		res, err := casScript.Run(
			ctx,
			s.client,
			[]string{rKey},
			fmt.Sprintf("%d", expectedVersion),
			fmt.Sprintf("%d", next.Version),
			string(payload),
			s.stateTTL.Milliseconds(),
		).Int()
		if err != nil {
			return breaker.Snapshot{}, fmt.Errorf("redisstore: cas script: %w", err)
		}
		if res == 1 {
			return next, nil
		}
		// Conflict detected: another worker updated the key; retry with fresh state.
	}

	return breaker.Snapshot{}, ErrCASConflict
}
