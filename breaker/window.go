package breaker

import "time"

// WindowType selects how failures are aggregated to decide when to open the circuit.
type WindowType int

const (
	// WindowTypeConsecutive trips the circuit after Config.MaxFailures consecutive failures.
	WindowTypeConsecutive WindowType = iota

	// WindowTypeCount evaluates failure rate over the last Config.WindowSize completed executions.
	WindowTypeCount

	// WindowTypeTime evaluates failure rate over 1-second buckets within Config.WindowDuration.
	WindowTypeTime
)

// String implements fmt.Stringer for WindowType.
func (w WindowType) String() string {
	switch w {
	case WindowTypeConsecutive:
		return "CONSECUTIVE"
	case WindowTypeCount:
		return "COUNT"
	case WindowTypeTime:
		return "TIME"
	default:
		return "UNKNOWN"
	}
}

// TimeBucket aggregates execution counts within a 1-second epoch bucket for time-based sliding windows.
type TimeBucket struct {
	EpochSec int64 `json:"sec"`
	Total    int   `json:"total"`
	Failures int   `json:"failures"`
}

// recordCountSample appends an outcome (0 = success, 1 = failure) to a bounded slice of size windowSize.
func recordCountSample(samples []uint8, failed bool, windowSize int) []uint8 {
	val := uint8(0)
	if failed {
		val = 1
	}
	samples = append(samples, val)
	if len(samples) > windowSize {
		samples = samples[len(samples)-windowSize:]
	}
	// Copy to avoid pinning old backing array indefinitely when serialized or stored in memory.
	out := make([]uint8, len(samples))
	copy(out, samples)
	return out
}

// countWindowStats computes total and failed counts from count-based samples.
func countWindowStats(samples []uint8) (total int, failures int) {
	total = len(samples)
	for _, s := range samples {
		if s != 0 {
			failures++
		}
	}
	return total, failures
}

// recordTimeBucket records an outcome into the 1-second bucket for now and prunes expired buckets.
func recordTimeBucket(buckets []TimeBucket, now time.Time, failed bool, windowDuration time.Duration) []TimeBucket {
	nowSec := now.Unix()
	windowSecs := int64(windowDuration / time.Second)
	if windowSecs < 1 {
		windowSecs = 1
	}
	cutoff := nowSec - windowSecs + 1

	// Prune expired buckets.
	pruned := make([]TimeBucket, 0, len(buckets)+1)
	var updated bool
	for _, b := range buckets {
		if b.EpochSec < cutoff {
			continue
		}
		if b.EpochSec == nowSec {
			b.Total++
			if failed {
				b.Failures++
			}
			updated = true
		}
		pruned = append(pruned, b)
	}
	if !updated {
		b := TimeBucket{EpochSec: nowSec, Total: 1}
		if failed {
			b.Failures = 1
		}
		pruned = append(pruned, b)
	}
	return pruned
}

// timeWindowStats computes total and failed counts over active buckets within windowDuration.
func timeWindowStats(buckets []TimeBucket, now time.Time, windowDuration time.Duration) (total int, failures int) {
	nowSec := now.Unix()
	windowSecs := int64(windowDuration / time.Second)
	if windowSecs < 1 {
		windowSecs = 1
	}
	cutoff := nowSec - windowSecs + 1

	for _, b := range buckets {
		if b.EpochSec < cutoff {
			continue
		}
		total += b.Total
		failures += b.Failures
	}
	return total, failures
}
