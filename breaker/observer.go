package breaker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"
)

// Outcome classifies the result of a circuit breaker execution for observability.
type Outcome string

const (
	OutcomeSuccess           Outcome = "success"
	OutcomeFailure           Outcome = "failure"
	OutcomeTimeout           Outcome = "timeout"
	OutcomeRejected          Outcome = "rejected"
	OutcomeValidationFailure Outcome = "validation_failure"
	OutcomePanic             Outcome = "panic"
	OutcomeCanceled          Outcome = "canceled"
)

// StateChangeEvent describes a circuit breaker state transition.
type StateChangeEvent struct {
	BreakerName string
	From        State
	To          State
	Timestamp   time.Time
}

// ExecutionEvent carries telemetry for every Execute call.
type ExecutionEvent struct {
	BreakerName string
	State       State
	Outcome     Outcome
	Source      DataSource
	Duration    time.Duration
	IsStale     bool
	CacheAge    time.Duration
	Err         error
}

// Observer receives structured lifecycle and execution events without imposing
// external telemetry dependencies on the core package.
type Observer interface {
	OnStateChange(ctx context.Context, event StateChangeEvent)
	OnExecution(ctx context.Context, event ExecutionEvent)
}

// NoopObserver discards all events.
type NoopObserver struct{}

func (NoopObserver) OnStateChange(context.Context, StateChangeEvent) {}
func (NoopObserver) OnExecution(context.Context, ExecutionEvent)     {}

// FuncObserver adapts plain functions into an Observer.
type FuncObserver struct {
	StateChangeFunc func(ctx context.Context, event StateChangeEvent)
	ExecutionFunc   func(ctx context.Context, event ExecutionEvent)
}

func (f FuncObserver) OnStateChange(ctx context.Context, event StateChangeEvent) {
	if f.StateChangeFunc != nil {
		f.StateChangeFunc(ctx, event)
	}
}

func (f FuncObserver) OnExecution(ctx context.Context, event ExecutionEvent) {
	if f.ExecutionFunc != nil {
		f.ExecutionFunc(ctx, event)
	}
}

// MultiObserver fans out events to multiple observers in order.
type MultiObserver struct {
	observers []Observer
}

// NewMultiObserver builds an Observer that delegates to all non-nil observers.
func NewMultiObserver(observers ...Observer) *MultiObserver {
	valid := make([]Observer, 0, len(observers))
	for _, o := range observers {
		if o != nil {
			valid = append(valid, o)
		}
	}
	return &MultiObserver{observers: valid}
}

func (m *MultiObserver) OnStateChange(ctx context.Context, event StateChangeEvent) {
	for _, o := range m.observers {
		o.OnStateChange(ctx, event)
	}
}

func (m *MultiObserver) OnExecution(ctx context.Context, event ExecutionEvent) {
	for _, o := range m.observers {
		o.OnExecution(ctx, event)
	}
}

// SlogObserver emits structured logs via the standard library log/slog package.
type SlogObserver struct {
	logger *slog.Logger
}

// NewSlogObserver creates an Observer backed by logger (defaults to slog.Default()).
func NewSlogObserver(logger *slog.Logger) *SlogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &SlogObserver{logger: logger}
}

func (o *SlogObserver) OnStateChange(ctx context.Context, event StateChangeEvent) {
	level := slog.LevelInfo
	if event.To == StateOpen {
		level = slog.LevelWarn
	}
	o.logger.Log(ctx, level, "circuit breaker state changed",
		slog.String("breaker", event.BreakerName),
		slog.String("from", event.From.String()),
		slog.String("to", event.To.String()),
		slog.Time("timestamp", event.Timestamp),
	)
}

func (o *SlogObserver) OnExecution(ctx context.Context, event ExecutionEvent) {
	attrs := []any{
		slog.String("breaker", event.BreakerName),
		slog.String("state", event.State.String()),
		slog.String("outcome", string(event.Outcome)),
		slog.String("source", event.Source.String()),
		slog.Duration("duration", event.Duration),
		slog.Bool("is_stale", event.IsStale),
	}
	if event.CacheAge > 0 {
		attrs = append(attrs, slog.Duration("cache_age", event.CacheAge))
	}
	if event.Err != nil {
		attrs = append(attrs, slog.String("error", event.Err.Error()))
	}

	switch event.Outcome {
	case OutcomeSuccess:
		o.logger.DebugContext(ctx, "circuit breaker execution succeeded", attrs...)
	case OutcomeRejected:
		o.logger.WarnContext(ctx, "circuit breaker rejected execution", attrs...)
	case OutcomeValidationFailure:
		o.logger.WarnContext(ctx, "circuit breaker data quality validation failed", attrs...)
	case OutcomePanic:
		o.logger.ErrorContext(ctx, "circuit breaker recovered panic", attrs...)
	default:
		o.logger.WarnContext(ctx, "circuit breaker execution degraded", attrs...)
	}
}

// MetricsSnapshot holds point-in-time counters captured by MetricsObserver.
type MetricsSnapshot struct {
	CurrentState       State
	StateTransitions   int64
	TotalExecutions    int64
	Successes          int64
	Failures           int64
	Timeouts           int64
	Rejections         int64
	ValidationFailures int64
	Panics             int64
	Canceled           int64
	CacheHits          int64
	FallbackHits       int64
	TotalDurationNanos int64
}

// MetricsObserver collects lock-free atomic metrics in memory, useful for health checks,
// tests, and zero-dependency Prometheus text exposition.
type MetricsObserver struct {
	breakerName        string
	currentState       atomic.Int32
	stateTransitions   atomic.Int64
	totalExecutions    atomic.Int64
	successes          atomic.Int64
	failures           atomic.Int64
	timeouts           atomic.Int64
	rejections         atomic.Int64
	validationFailures atomic.Int64
	panics             atomic.Int64
	canceled           atomic.Int64
	cacheHits          atomic.Int64
	fallbackHits       atomic.Int64
	totalDurationNanos atomic.Int64
}

// NewMetricsObserver creates a new lock-free MetricsObserver.
func NewMetricsObserver(breakerName string) *MetricsObserver {
	if breakerName == "" {
		breakerName = "default"
	}
	return &MetricsObserver{breakerName: breakerName}
}

func (m *MetricsObserver) OnStateChange(_ context.Context, event StateChangeEvent) {
	m.currentState.Store(int32(event.To))
	m.stateTransitions.Add(1)
}

func (m *MetricsObserver) OnExecution(_ context.Context, event ExecutionEvent) {
	m.currentState.Store(int32(event.State))
	m.totalExecutions.Add(1)
	m.totalDurationNanos.Add(event.Duration.Nanoseconds())

	switch event.Outcome {
	case OutcomeSuccess:
		m.successes.Add(1)
	case OutcomeFailure:
		m.failures.Add(1)
	case OutcomeTimeout:
		m.timeouts.Add(1)
	case OutcomeRejected:
		m.rejections.Add(1)
	case OutcomeValidationFailure:
		m.validationFailures.Add(1)
	case OutcomePanic:
		m.panics.Add(1)
	case OutcomeCanceled:
		m.canceled.Add(1)
	}

	switch event.Source {
	case SourceCache:
		m.cacheHits.Add(1)
	case SourceFallback:
		m.fallbackHits.Add(1)
	}
}

// Snapshot returns a consistent-enough point-in-time read of all atomic counters.
func (m *MetricsObserver) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		CurrentState:       State(m.currentState.Load()),
		StateTransitions:   m.stateTransitions.Load(),
		TotalExecutions:    m.totalExecutions.Load(),
		Successes:          m.successes.Load(),
		Failures:           m.failures.Load(),
		Timeouts:           m.timeouts.Load(),
		Rejections:         m.rejections.Load(),
		ValidationFailures: m.validationFailures.Load(),
		Panics:             m.panics.Load(),
		Canceled:           m.canceled.Load(),
		CacheHits:          m.cacheHits.Load(),
		FallbackHits:       m.fallbackHits.Load(),
		TotalDurationNanos: m.totalDurationNanos.Load(),
	}
}

// PrometheusText formats the collected counters in Prometheus text exposition format
// with zero external dependencies.
func (m *MetricsObserver) PrometheusText() string {
	s := m.Snapshot()
	name := strings.ReplaceAll(m.breakerName, `"`, `\"`)
	var b strings.Builder
	fmt.Fprintf(&b, "# HELP data_breaker_state Current circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF-OPEN).\n")
	fmt.Fprintf(&b, "# TYPE data_breaker_state gauge\n")
	fmt.Fprintf(&b, "data_breaker_state{breaker=%q} %d\n", name, int(s.CurrentState))

	fmt.Fprintf(&b, "# HELP data_breaker_state_transitions_total Total state transitions.\n")
	fmt.Fprintf(&b, "# TYPE data_breaker_state_transitions_total counter\n")
	fmt.Fprintf(&b, "data_breaker_state_transitions_total{breaker=%q} %d\n", name, s.StateTransitions)

	fmt.Fprintf(&b, "# HELP data_breaker_executions_total Total executions partitioned by outcome.\n")
	fmt.Fprintf(&b, "# TYPE data_breaker_executions_total counter\n")
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"success\"} %d\n", name, s.Successes)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"failure\"} %d\n", name, s.Failures)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"timeout\"} %d\n", name, s.Timeouts)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"rejected\"} %d\n", name, s.Rejections)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"validation_failure\"} %d\n", name, s.ValidationFailures)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"panic\"} %d\n", name, s.Panics)
	fmt.Fprintf(&b, "data_breaker_executions_total{breaker=%q,outcome=\"canceled\"} %d\n", name, s.Canceled)

	fmt.Fprintf(&b, "# HELP data_breaker_degraded_responses_total Total degraded responses served from cache or fallback.\n")
	fmt.Fprintf(&b, "# TYPE data_breaker_degraded_responses_total counter\n")
	fmt.Fprintf(&b, "data_breaker_degraded_responses_total{breaker=%q,source=\"cache\"} %d\n", name, s.CacheHits)
	fmt.Fprintf(&b, "data_breaker_degraded_responses_total{breaker=%q,source=\"fallback\"} %d\n", name, s.FallbackHits)

	return b.String()
}
