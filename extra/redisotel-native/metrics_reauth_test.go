package redisotel

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestReAuthMetricRecorded(t *testing.T) {
	ctx := context.Background()
	rec, reader := newTestRecorder(t, MetricGroupFlagConnectionAdvanced)

	rec.RecordConnectionReAuth(ctx, "pooled", "accepted")
	rec.RecordConnectionReAuth(ctx, "pooled", "rejected")
	rec.RecordConnectionReAuth(ctx, "pubsub", "transport_error")

	got := collectMetrics(t, reader)
	if MetricConnectionReAuth != "redis.client.connection.reauth" {
		t.Fatalf("MetricConnectionReAuth = %q", MetricConnectionReAuth)
	}
	sum, ok := got[MetricConnectionReAuth].Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s is %T, want metricdata.Sum[int64]", MetricConnectionReAuth, got[MetricConnectionReAuth].Data)
	}
	if !sum.IsMonotonic {
		t.Fatalf("%s is not monotonic, want a counter", MetricConnectionReAuth)
	}
	if len(sum.DataPoints) != 3 {
		t.Fatalf("data points = %d, want 3", len(sum.DataPoints))
	}
	want := map[string]bool{
		"pooled/accepted":        false,
		"pooled/rejected":        false,
		"pubsub/transport_error": false,
	}
	for _, dp := range sum.DataPoints {
		if dp.Value != 1 {
			t.Fatalf("value = %d, want 1", dp.Value)
		}
		if attrString(t, dp.Attributes, AttrDBSystemName) != DBSystemRedis {
			t.Fatalf("db.system.name = %q", attrString(t, dp.Attributes, AttrDBSystemName))
		}
		key := attrString(t, dp.Attributes, AttrRedisClientConnectionKind) + "/" +
			attrString(t, dp.Attributes, AttrRedisClientConnectionReAuthOutcome)
		if _, ok := want[key]; !ok {
			t.Fatalf("unexpected data point %q: %v", key, dp.Attributes.ToSlice())
		}
		want[key] = true
	}
	for key, seen := range want {
		if !seen {
			t.Fatalf("missing data point %q", key)
		}
	}
}

func TestReAuthMetricDisabledGroup(t *testing.T) {
	rec, reader := newTestRecorder(t, MetricGroupFlagCommand)
	rec.RecordConnectionReAuth(context.Background(), "pooled", "accepted")
	if _, present := collectMetrics(t, reader)[MetricConnectionReAuth]; present {
		t.Fatal("reauth metric recorded although the connection-advanced group is disabled")
	}
}
