package breaker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// CacheEntry wraps cached data with the timestamp when it was produced so
// pipelines can enforce MaxStaleness TTLs and emit freshness metadata.
type CacheEntry[T any] struct {
	Data    T         `json:"data"`
	SavedAt time.Time `json:"saved_at"`
}

// CacheStore persists the last known good payload for stale-data fallback.
type CacheStore[T any] interface {
	Save(ctx context.Context, key string, entry CacheEntry[T]) error
	Load(ctx context.Context, key string) (CacheEntry[T], error)
}

// MemoryCache is a thread-safe in-memory CacheStore implementation.
type MemoryCache[T any] struct {
	mu      sync.RWMutex
	entries map[string]CacheEntry[T]
}

// NewMemoryCache initializes an empty in-memory CacheStore.
func NewMemoryCache[T any]() *MemoryCache[T] {
	return &MemoryCache[T]{
		entries: make(map[string]CacheEntry[T]),
	}
}

func (c *MemoryCache[T]) Save(ctx context.Context, key string, entry CacheEntry[T]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = entry
	return nil
}

func (c *MemoryCache[T]) Load(ctx context.Context, key string) (CacheEntry[T], error) {
	if err := ctx.Err(); err != nil {
		return CacheEntry[T]{}, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[key]
	if !ok {
		return CacheEntry[T]{}, ErrCacheMiss
	}
	return entry, nil
}

// FileCache persists cached entries as JSON files inside a directory using
// atomic write-and-rename so concurrent readers never observe partial/corrupt files.
type FileCache[T any] struct {
	dir string
	mu  sync.RWMutex
}

// NewFileCache initializes a FileCache rooted at dir (creating dir if needed on Save).
func NewFileCache[T any](dir string) *FileCache[T] {
	return &FileCache[T]{dir: dir}
}

func (c *FileCache[T]) pathForKey(key string) string {
	// Sanitize key to a safe single-segment filename.
	safe := filepath.Base(key)
	if safe == "." || safe == "/" || safe == "" {
		safe = "default"
	}
	return filepath.Join(c.dir, safe+".json")
}

// Save writes entry atomically via a temporary file + os.Rename.
func (c *FileCache[T]) Save(ctx context.Context, key string, entry CacheEntry[T]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := json.MarshalIndent(entry, "", "  ")
	if err != nil {
		return fmt.Errorf("breaker: marshal cache entry: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if err := os.MkdirAll(c.dir, 0o750); err != nil {
		return fmt.Errorf("breaker: create cache dir: %w", err)
	}

	target := c.pathForKey(key)
	tmpFile, err := os.CreateTemp(c.dir, ".breaker-cache-*.tmp")
	if err != nil {
		return fmt.Errorf("breaker: create temp cache file: %w", err)
	}
	tmpName := tmpFile.Name()

	cleanup := func() {
		_ = os.Remove(tmpName)
	}

	if _, err := tmpFile.Write(payload); err != nil {
		_ = tmpFile.Close()
		cleanup()
		return fmt.Errorf("breaker: write temp cache file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		cleanup()
		return fmt.Errorf("breaker: sync temp cache file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		cleanup()
		return fmt.Errorf("breaker: close temp cache file: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		cleanup()
		return fmt.Errorf("breaker: rename temp cache file: %w", err)
	}
	return nil
}

// Load reads and decodes the JSON cache file for key.
func (c *FileCache[T]) Load(ctx context.Context, key string) (CacheEntry[T], error) {
	if err := ctx.Err(); err != nil {
		return CacheEntry[T]{}, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	raw, err := os.ReadFile(c.pathForKey(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return CacheEntry[T]{}, ErrCacheMiss
		}
		return CacheEntry[T]{}, fmt.Errorf("breaker: read cache file: %w", err)
	}

	var entry CacheEntry[T]
	if err := json.Unmarshal(raw, &entry); err != nil {
		return CacheEntry[T]{}, fmt.Errorf("breaker: decode cache entry: %w", err)
	}
	return entry, nil
}
