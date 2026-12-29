package breaker

import (
	"encoding/json"
	"fmt"
	"time"
)

// State represents the current state of a circuit breaker.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

// String implements fmt.Stringer for readable logs, metrics, and debugging.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}

// MarshalJSON encodes State as its human-readable string name.
func (s State) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// UnmarshalJSON decodes State from either its string name or integer value.
func (s *State) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		switch str {
		case "CLOSED":
			*s = StateClosed
			return nil
		case "OPEN":
			*s = StateOpen
			return nil
		case "HALF-OPEN":
			*s = StateHalfOpen
			return nil
		default:
			return fmt.Errorf("breaker: unknown state %q", str)
		}
	}

	var num int
	if err := json.Unmarshal(data, &num); err != nil {
		return fmt.Errorf("breaker: invalid state %s: %w", string(data), err)
	}
	st := State(num)
	if st < StateClosed || st > StateHalfOpen {
		return fmt.Errorf("breaker: out-of-range state %d", num)
	}
	*s = st
	return nil
}

// DataSource identifies where the data returned by Execute originated.
type DataSource int

const (
	SourceNone DataSource = iota
	SourceLive
	SourceCache
	SourceFallback
)

// String implements fmt.Stringer for DataSource.
func (d DataSource) String() string {
	switch d {
	case SourceNone:
		return "NONE"
	case SourceLive:
		return "LIVE"
	case SourceCache:
		return "CACHE"
	case SourceFallback:
		return "FALLBACK"
	default:
		return "UNKNOWN"
	}
}

// Result carries the typed payload together with data freshness and lineage metadata
// so downstream data pipelines can distinguish live data from stale/fallback responses.
type Result[T any] struct {
	Value     T
	Source    DataSource
	IsStale   bool
	CachedAt  time.Time
	Age       time.Duration
	State     State
	OriginErr error
}
