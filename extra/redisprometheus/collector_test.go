package redisprometheus

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/redis/go-redis/v9"
)

type statGetter redis.PoolStats

func (s *statGetter) PoolStats() *redis.PoolStats {
	return (*redis.PoolStats)(s)
}

func TestCollector(t *testing.T) {
	// The pedantic registry also checks that Collect only sends described metrics.
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(NewCollector("app", "redis", &statGetter{
		Hits:            1,
		Misses:          2,
		Timeouts:        3,
		WaitCount:       4,
		WaitDurationNs:  int64(1500 * time.Millisecond),
		PendingRequests: 5,
		TotalConns:      6,
		IdleConns:       7,
		StaleConns:      8,
	}))

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	counters := make(map[string]float64)
	gauges := make(map[string]float64)
	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			if c := m.GetCounter(); c != nil {
				counters[mf.GetName()] = c.GetValue()
			}
			if g := m.GetGauge(); g != nil {
				gauges[mf.GetName()] = g.GetValue()
			}
		}
	}

	checkMetrics(t, "counter", counters, map[string]float64{
		"app_redis_pool_hit_total":                   1,
		"app_redis_pool_miss_total":                  2,
		"app_redis_pool_timeout_total":               3,
		"app_redis_pool_wait_total":                  4,
		"app_redis_pool_wait_duration_seconds_total": 1.5,
		"app_redis_pool_conn_stale_total":            8,
	})
	checkMetrics(t, "gauge", gauges, map[string]float64{
		"app_redis_pool_pending_requests_current": 5,
		"app_redis_pool_conn_total_current":       6,
		"app_redis_pool_conn_idle_current":        7,
	})
}

func checkMetrics(t *testing.T, kind string, got, want map[string]float64) {
	t.Helper()

	if len(got) != len(want) {
		t.Errorf("got %d %s metrics, want %d: %v", len(got), kind, len(want), got)
	}
	for name, value := range want {
		if v, ok := got[name]; !ok || v != value {
			t.Errorf("%s %s = %v (present: %t), want %v", kind, name, v, ok, value)
		}
	}
}
