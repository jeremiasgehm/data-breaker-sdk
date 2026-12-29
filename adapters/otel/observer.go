package otelobserver

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

const instrumentationName = "github.com/jeremiasgehm/data-breaker-sdk/adapters/otel"

// Observer implements breaker.Observer using OpenTelemetry metrics and span events.
type Observer struct {
	executions       metric.Int64Counter
	stateTransitions metric.Int64Counter
	durationMs       metric.Float64Histogram
	cacheAgeMs       metric.Float64Histogram
	currentState     metric.Int64Gauge
}

// New creates an OpenTelemetry Observer backed by meterProvider.
// If meterProvider is nil, otel.GetMeterProvider() is used.
func New(meterProvider metric.MeterProvider) (*Observer, error) {
	if meterProvider == nil {
		meterProvider = otel.GetMeterProvider()
	}
	meter := meterProvider.Meter(instrumentationName)

	executions, err := meter.Int64Counter(
		"data_breaker.executions",
		metric.WithDescription("Total circuit breaker executions partitioned by outcome, state, and data source"),
		metric.WithUnit("{execution}"),
	)
	if err != nil {
		return nil, fmt.Errorf("otelobserver: create executions counter: %w", err)
	}

	stateTransitions, err := meter.Int64Counter(
		"data_breaker.state_transitions",
		metric.WithDescription("Total circuit breaker state transitions"),
		metric.WithUnit("{transition}"),
	)
	if err != nil {
		return nil, fmt.Errorf("otelobserver: create state_transitions counter: %w", err)
	}

	durationMs, err := meter.Float64Histogram(
		"data_breaker.execution.duration",
		metric.WithDescription("Circuit breaker execution duration in milliseconds"),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return nil, fmt.Errorf("otelobserver: create duration histogram: %w", err)
	}

	cacheAgeMs, err := meter.Float64Histogram(
		"data_breaker.cache.age",
		metric.WithDescription("Age of stale cached data served during fallback in milliseconds"),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return nil, fmt.Errorf("otelobserver: create cache age histogram: %w", err)
	}

	currentState, err := meter.Int64Gauge(
		"data_breaker.state",
		metric.WithDescription("Current circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF-OPEN)"),
	)
	if err != nil {
		return nil, fmt.Errorf("otelobserver: create state gauge: %w", err)
	}

	return &Observer{
		executions:       executions,
		stateTransitions: stateTransitions,
		durationMs:       durationMs,
		cacheAgeMs:       cacheAgeMs,
		currentState:     currentState,
	}, nil
}

// OnStateChange records a state transition counter, updates the state gauge, and annotates any active trace span.
func (o *Observer) OnStateChange(ctx context.Context, event breaker.StateChangeEvent) {
	attrs := []attribute.KeyValue{
		attribute.String("breaker.name", event.BreakerName),
		attribute.String("breaker.from_state", event.From.String()),
		attribute.String("breaker.to_state", event.To.String()),
	}
	o.stateTransitions.Add(ctx, 1, metric.WithAttributes(attrs...))
	o.currentState.Record(ctx, int64(event.To), metric.WithAttributes(
		attribute.String("breaker.name", event.BreakerName),
	))

	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.AddEvent("data_breaker.state_change", trace.WithAttributes(attrs...))
	}
}

// OnExecution records execution count, latency, stale cache age, state gauge, and span attributes/events.
func (o *Observer) OnExecution(ctx context.Context, event breaker.ExecutionEvent) {
	execAttrs := []attribute.KeyValue{
		attribute.String("breaker.name", event.BreakerName),
		attribute.String("breaker.state", event.State.String()),
		attribute.String("breaker.outcome", string(event.Outcome)),
		attribute.String("breaker.source", event.Source.String()),
		attribute.Bool("breaker.is_stale", event.IsStale),
	}

	o.executions.Add(ctx, 1, metric.WithAttributes(execAttrs...))
	o.durationMs.Record(ctx, float64(event.Duration.Microseconds())/1000.0, metric.WithAttributes(
		attribute.String("breaker.name", event.BreakerName),
		attribute.String("breaker.outcome", string(event.Outcome)),
		attribute.String("breaker.source", event.Source.String()),
	))
	o.currentState.Record(ctx, int64(event.State), metric.WithAttributes(
		attribute.String("breaker.name", event.BreakerName),
	))

	if event.Source == breaker.SourceCache {
		o.cacheAgeMs.Record(ctx, float64(event.CacheAge.Microseconds())/1000.0, metric.WithAttributes(
			attribute.String("breaker.name", event.BreakerName),
		))
	}

	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(execAttrs...)
		if event.Source == breaker.SourceCache {
			span.SetAttributes(attribute.Int64("breaker.cache_age_ms", event.CacheAge.Milliseconds()))
		}
		if event.Err != nil {
			span.RecordError(event.Err)
		}
	}
}
