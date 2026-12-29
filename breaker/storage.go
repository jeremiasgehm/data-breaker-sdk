package breaker

import (
	"context"
	"sync"
	"time"
)

// Snapshot is the complete, serializable state of a circuit breaker at a point in time.
// Expressing state transitions as pure functions over Snapshot guarantees identical
// semantics across single-process MemoryStorage and distributed backends like Redis.
type Snapshot struct {
	State                State        `json:"state"`
	Generation           uint64       `json:"generation"`
	Version              uint64       `json:"version"`
	ConsecutiveFailures  int          `json:"consecutive_failures"`
	ConsecutiveSuccesses int          `json:"consecutive_successes"`
	TotalRequests        int          `json:"total_requests"`
	TotalFailures        int          `json:"total_failures"`
	TotalSuccesses       int          `json:"total_successes"`
	HalfOpenInFlight     int          `json:"half_open_in_flight"`
	HalfOpenSuccesses    int          `json:"half_open_successes"`
	OpenedAt             time.Time    `json:"opened_at"`
	LastErrorAt          time.Time    `json:"last_error_at"`
	CountSamples         []uint8      `json:"count_samples,omitempty"`
	TimeBuckets          []TimeBucket `json:"time_buckets,omitempty"`
}

// clone returns a deep copy of Snapshot so mutations never alias shared slice backing arrays.
func (s Snapshot) clone() Snapshot {
	cp := s
	if len(s.CountSamples) > 0 {
		cp.CountSamples = make([]uint8, len(s.CountSamples))
		copy(cp.CountSamples, s.CountSamples)
	}
	if len(s.TimeBuckets) > 0 {
		cp.TimeBuckets = make([]TimeBucket, len(s.TimeBuckets))
		copy(cp.TimeBuckets, s.TimeBuckets)
	}
	return cp
}

// Storage persists and atomically updates circuit breaker state for a given key.
// Implementations must serialize concurrent Update calls for the same key
// (e.g., via sync.Mutex in memory or CAS/Lua scripts in Redis).
type Storage interface {
	Get(ctx context.Context, key string) (Snapshot, error)
	Update(ctx context.Context, key string, fn func(current Snapshot) (Snapshot, error)) (Snapshot, error)
}

// MemoryStorage is a thread-safe, zero-dependency in-memory Storage implementation.
// A single MemoryStorage instance can safely back multiple named circuit breakers.
type MemoryStorage struct {
	mu      sync.Mutex
	entries map[string]Snapshot
}

// NewMemoryStorage initializes an empty MemoryStorage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		entries: make(map[string]Snapshot),
	}
}

// Get returns a copy of the current Snapshot for key, defaulting to StateClosed if unseen.
func (s *MemoryStorage) Get(ctx context.Context, key string) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	snap, ok := s.entries[key]
	if !ok {
		return Snapshot{State: StateClosed}, nil
	}
	return snap.clone(), nil
}

// Update atomically reads, transforms via fn, and persists the Snapshot for key.
func (s *MemoryStorage) Update(ctx context.Context, key string, fn func(current Snapshot) (Snapshot, error)) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	current, ok := s.entries[key]
	if !ok {
		current = Snapshot{State: StateClosed}
	} else {
		current = current.clone()
	}

	next, err := fn(current)
	if err != nil {
		return current, err
	}

	next.Version = current.Version + 1
	s.entries[key] = next.clone()
	return next, nil
}
