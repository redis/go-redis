package redisotel

import (
	"maps"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/redis/go-redis/v9"
)

func TestPubSubDropCounter(t *testing.T) {
	rec, reader := newTestRecorder(t, MetricGroupFlagPubSub)
	var drops redis.OTelPubSubDropRecorder = rec
	drops.RecordPubSubDrop(t.Context(), "backlog_overflow", 5)
	drops.RecordPubSubDrop(t.Context(), "backlog_overflow", 1)
	drops.RecordPubSubDrop(t.Context(), "send_timeout", 1)

	metrics := collectMetrics(t, reader)
	if _, ok := metrics[MetricPubSubMessages]; ok {
		t.Fatal("drops changed the sent/received message counter")
	}
	m := metrics["redis.client.pubsub.dropped_messages"]
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok || !sum.IsMonotonic || m.Unit != "{message}" {
		t.Fatalf("expected a monotonic message counter, got %+v", m)
	}
	got := make(map[string]int64)
	for _, point := range sum.DataPoints {
		got[attrString(t, point.Attributes, "redis.client.pubsub.drop_reason")] += point.Value
	}
	want := map[string]int64{"backlog_overflow": 6, "send_timeout": 1}
	if !maps.Equal(got, want) {
		t.Fatalf("drops by reason = %v, want %v", got, want)
	}
}

func TestPubSubDropCounterDisabled(t *testing.T) {
	rec, reader := newTestRecorder(t, MetricGroupFlagCommand)
	rec.RecordPubSubDrop(t.Context(), "send_timeout", 1)
	if _, ok := collectMetrics(t, reader)[MetricPubSubDroppedMessages]; ok {
		t.Fatal("recorded drops with Pub/Sub metrics disabled")
	}
}
