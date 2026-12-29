package otelobserver_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	otelobserver "github.com/jeremiasgehm/data-breaker-sdk/adapters/otel"
	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

func TestOtelObserverRecordsMetricsAndSpanEvents(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	spanRecorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	obs, err := otelobserver.New(mp)
	if err != nil {
		t.Fatalf("otelobserver.New: %v", err)
	}

	now := time.Date(2026, 12, 1, 15, 0, 0, 0, time.UTC)
	cache := breaker.NewMemoryCache[string]()

	db := breaker.MustNew(breaker.Config[string]{
		Name:        "warehouse-sync",
		MaxFailures: 1,
		Cache:       cache,
		Observer:    obs,
		Clock:       func() time.Time { return now },
	}, nil)

	tracer := tp.Tracer("test-pipeline")

	// 1. Live success inside an active trace span.
	ctx, span1 := tracer.Start(context.Background(), "ingest-live")
	_, err = db.Execute(ctx, func(context.Context) (string, error) {
		return "fresh-batch", nil
	}, nil)
	span1.End()
	if err != nil {
		t.Fatalf("live execute failed: %v", err)
	}

	// 2. Failure trips circuit and serves stale cache inside another active span.
	now = now.Add(45 * time.Second)
	ctx2, span2 := tracer.Start(context.Background(), "ingest-degraded")
	res, err := db.Execute(ctx2, func(context.Context) (string, error) {
		return "", errors.New("upstream timeout")
	}, nil)
	span2.End()
	if err != nil || !res.IsStale || res.Source != breaker.SourceCache {
		t.Fatalf("expected stale cache hit, got res=%+v err=%v", res, err)
	}

	// Collect and verify all expected OTel metric instruments.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect metrics: %v", err)
	}

	found := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			found[m.Name] = true
		}
	}

	expectedMetrics := []string{
		"data_breaker.executions",
		"data_breaker.state_transitions",
		"data_breaker.execution.duration",
		"data_breaker.cache.age",
		"data_breaker.state",
	}
	for _, name := range expectedMetrics {
		if !found[name] {
			t.Errorf("expected OTel metric %q to be recorded; found=%v", name, found)
		}
	}

	// Verify span events/attributes on the degraded span.
	ended := spanRecorder.Ended()
	if len(ended) != 2 {
		t.Fatalf("expected 2 ended spans, got %d", len(ended))
	}
	degradedSpan := ended[1]
	if len(degradedSpan.Events()) == 0 {
		t.Fatalf("expected state_change / exception span events on degraded span")
	}
}
