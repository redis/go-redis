package redisotel

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// pipelineReplyHook supplies command results at the end of the public client's
// pipeline hook chain, without requiring a Redis server for this test.
type pipelineReplyHook struct{ secondErr error }

func (pipelineReplyHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (pipelineReplyHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}
func (h pipelineReplyHook) ProcessPipelineHook(_ redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		cmds[0].SetErr(redis.Nil)
		cmds[1].SetErr(h.secondErr)
		return redis.Nil // Exec returns the first command's error.
	}
}

func TestPipelineTelemetryAfterCacheMiss(t *testing.T) {
	commandErr := errors.New("ERR value is not an integer or out of range")
	for _, tc := range []struct {
		name       string
		secondErr  error
		spanCode   codes.Code
		metricCode string
	}{
		{name: "miss only", spanCode: codes.Unset, metricCode: "nil"},
		{name: "miss before error", secondErr: commandErr, spanCode: codes.Error, metricCode: "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			exporter := tracetest.NewInMemoryExporter()
			tracer := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSyncer(exporter))
			t.Cleanup(func() { _ = tracer.Shutdown(ctx) })
			reader := sdkmetric.NewManualReader()
			meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = meter.Shutdown(ctx) })

			client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
			t.Cleanup(func() { _ = client.Close() })
			if err := InstrumentTracing(client, WithTracerProvider(tracer)); err != nil {
				t.Fatal(err)
			}
			if err := InstrumentMetrics(client, WithMeterProvider(meter)); err != nil {
				t.Fatal(err)
			}
			client.AddHook(pipelineReplyHook{tc.secondErr})

			pipe := client.Pipeline()
			pipe.Get(ctx, "missing")
			second := pipe.Incr(ctx, "counter")
			if _, err := pipe.Exec(ctx); !errors.Is(err, redis.Nil) {
				t.Fatalf("Exec error = %v, want redis.Nil", err)
			}
			if err := second.Err(); err != tc.secondErr {
				t.Errorf("second command error = %v, want %v", err, tc.secondErr)
			}

			spans := exporter.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("got %d spans, want 1", len(spans))
			}
			if got := spans[0].Status.Code; got != tc.spanCode {
				t.Errorf("span status = %v, want %v", got, tc.spanCode)
			}
			if tc.secondErr != nil && spans[0].Status.Description != tc.secondErr.Error() {
				t.Errorf("span error = %q, want %q", spans[0].Status.Description, tc.secondErr)
			}

			var rm metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &rm); err != nil {
				t.Fatal(err)
			}
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "db.client.connections.use_time" {
						continue
					}
					histogram := m.Data.(metricdata.Histogram[float64])
					if len(histogram.DataPoints) != 1 {
						t.Fatalf("got %d histogram points, want 1", len(histogram.DataPoints))
					}
					status, ok := histogram.DataPoints[0].Attributes.Value(attribute.Key("status"))
					if !ok || status.AsString() != tc.metricCode {
						t.Errorf("metric status = %q, want %q", status.AsString(), tc.metricCode)
					}
					return
				}
			}
			t.Error("pipeline histogram not exported")
		})
	}
}
