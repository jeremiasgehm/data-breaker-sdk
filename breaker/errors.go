package breaker

import (
	"errors"
	"fmt"
)

var (
	// ErrCircuitOpen is returned when the circuit breaker is open and no fallback succeeds.
	ErrCircuitOpen = errors.New("breaker: circuit is open")

	// ErrTooManyRequests is returned in half-open state when HalfOpenMaxRequests is already reached.
	ErrTooManyRequests = errors.New("breaker: too many concurrent requests in half-open state")

	// ErrDataQuality is returned when live data fails the configured Data Quality Validator.
	ErrDataQuality = errors.New("breaker: data quality validation failed")

	// ErrPanic is returned when the protected action panics.
	ErrPanic = errors.New("breaker: panic recovered during execution")

	// ErrCacheMiss is returned by a CacheStore when no cached entry exists for the requested key.
	ErrCacheMiss = errors.New("breaker: cache miss")

	// ErrCacheStale is returned when a cached entry exists but exceeds Config.MaxStaleness.
	ErrCacheStale = errors.New("breaker: cached data exceeded max staleness")

	// ErrInvalidConfig is returned when Config contains invalid parameters.
	ErrInvalidConfig = errors.New("breaker: invalid configuration")
)

// DataQualityError wraps a validation failure from Config.Validator so callers can
// match either ErrDataQuality or the original validation error via errors.Is / errors.As.
type DataQualityError struct {
	Cause error
}

func (e *DataQualityError) Error() string {
	if e.Cause == nil {
		return ErrDataQuality.Error()
	}
	return fmt.Sprintf("%s: %v", ErrDataQuality.Error(), e.Cause)
}

func (e *DataQualityError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrDataQuality}
	}
	return []error{ErrDataQuality, e.Cause}
}

// PanicError wraps a recovered panic value and stack trace from a protected action.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("%s: %v", ErrPanic.Error(), e.Value)
}

func (e *PanicError) Unwrap() error {
	return ErrPanic
}
