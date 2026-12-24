package redisotel

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"

	"github.com/redis/go-redis/v9"
)

type testPoolStatsClient struct {
	stats *redis.PoolStats
}

func (c *testPoolStatsClient) Options() *redis.Options {
	return &redis.Options{PoolSize: 10}
}

func (c *testPoolStatsClient) PoolStats() *redis.PoolStats {
	return c.stats
}

func TestReportPoolStatsUsage(t *testing.T) {
	var reported []error
	previous := otel.GetErrorHandler()
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		reported = append(reported, err)
	}))
	t.Cleanup(func() { otel.SetErrorHandler(previous) })

	tests := []struct {
		name  string
		total uint32
		idle  uint32
	}{
		{name: "empty"},
		{name: "all idle", total: 3, idle: 3},
		{name: "all used", total: 3},
		{name: "mixed", total: 5, idle: 2},
		{name: "maximum total", total: math.MaxUint32, idle: 1},
		{name: "maximum idle", total: math.MaxUint32, idle: math.MaxUint32},
		{name: "idle exceeds zero", idle: 1},
		{name: "idle exceeds total", total: 1, idle: 3},
		{name: "maximum invalid idle", idle: math.MaxUint32},
	}
	for _, semconv := range []bool{false, true} {
		t.Run(fmt.Sprintf("semconv=%t", semconv), func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					ctx := context.Background()
					reader := sdkmetric.NewManualReader()
					mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
					t.Cleanup(func() { _ = mp.Shutdown(ctx) })

					client := &testPoolStatsClient{stats: &redis.PoolStats{
						TotalConns: tt.total,
						IdleConns:  tt.idle,
						Hits:       7,
					}}
					conf := newConfig(WithSemConvCompliantMetrics(semconv))
					conf.meter = mp.Meter("test")
					conf.attrs = append(conf.attrs, attribute.String("pool.name", "test-pool"))
					if _, err := reportPoolStats(client, conf); err != nil {
						t.Fatalf("reportPoolStats: %v", err)
					}

					// Invalid samples must not reuse an earlier observation or
					// prevent valid observations in later collections.
					for _, stats := range []*redis.PoolStats{
						{TotalConns: 4, IdleConns: 1, Hits: 7},
						client.stats,
						{TotalConns: 4, IdleConns: 1, Hits: 7},
					} {
						client.stats = stats
						invalid := client.stats.IdleConns > client.stats.TotalConns
						var rm metricdata.ResourceMetrics
						reported = nil
						if err := reader.Collect(ctx, &rm); err != nil {
							t.Fatalf("Collect: %v", err)
						}
						if invalid {
							want := fmt.Sprintf("redisotel: invalid pool stats: idle connections (%d) exceed total connections (%d)",
								client.stats.IdleConns, client.stats.TotalConns)
							if len(reported) != 1 || reported[0].Error() != want {
								t.Errorf("reported errors = %v, want [%q]", reported, want)
							}
						} else if len(reported) != 0 {
							t.Errorf("unexpected reported errors: %v", reported)
						}

						usage := make(map[string]int64)
						var hits int64
						for _, sm := range rm.ScopeMetrics {
							for _, m := range sm.Metrics {
								switch m.Name {
								case "db.client.connections.usage":
									sum, ok := m.Data.(metricdata.Sum[int64])
									if !ok {
										t.Fatalf("usage aggregation = %T, want Sum[int64]", m.Data)
									}
									if sum.IsMonotonic {
										t.Error("usage must remain a non-monotonic sum")
									}
									for _, point := range sum.DataPoints {
										pool, _ := point.Attributes.Value("pool.name")
										if pool.AsString() != "test-pool" {
											t.Errorf("pool.name = %v, want test-pool", pool)
										}
										state, _ := point.Attributes.Value("state")
										if _, exists := usage[state.AsString()]; exists {
											t.Errorf("duplicate usage state %q", state.AsString())
										}
										usage[state.AsString()] = point.Value
									}
								case "db.client.connections.hits":
									sum, ok := m.Data.(metricdata.Sum[int64])
									if !ok || len(sum.DataPoints) != 1 {
										t.Fatalf("unexpected hits aggregation: %#v", m.Data)
									}
									hits = sum.DataPoints[0].Value
								}
							}
						}
						wantUsage := make(map[string]int64)
						if !invalid {
							wantUsage["idle"] = int64(client.stats.IdleConns)
							wantUsage["used"] = int64(client.stats.TotalConns) - int64(client.stats.IdleConns)
						}
						if !reflect.DeepEqual(usage, wantUsage) {
							t.Errorf("usage = %v, want %v", usage, wantUsage)
						}
						if hits != 7 {
							t.Errorf("hits = %d, want 7 even when usage is invalid", hits)
						}
					}
				})
			}
		})
	}
}

func Test_poolStatsAttrs(t *testing.T) {
	t.Parallel()
	type args struct {
		conf *config
	}
	tests := []struct {
		name          string
		args          args
		wantPoolAttrs attribute.Set
		wantIdleAttrs attribute.Set
		wantUsedAttrs attribute.Set
	}{
		{
			name: "#3122",
			args: func() args {
				conf := &config{
					attrs: make([]attribute.KeyValue, 0, 4),
				}
				conf.attrs = append(conf.attrs, attribute.String("foo1", "bar1"), attribute.String("foo2", "bar2"))
				conf.attrs = append(conf.attrs, attribute.String("pool.name", "pool1"))
				return args{conf: conf}
			}(),
			wantPoolAttrs: attribute.NewSet(attribute.String("foo1", "bar1"), attribute.String("foo2", "bar2"),
				attribute.String("pool.name", "pool1")),
			wantIdleAttrs: attribute.NewSet(attribute.String("foo1", "bar1"), attribute.String("foo2", "bar2"),
				attribute.String("pool.name", "pool1"), attribute.String("state", "idle")),
			wantUsedAttrs: attribute.NewSet(attribute.String("foo1", "bar1"), attribute.String("foo2", "bar2"),
				attribute.String("pool.name", "pool1"), attribute.String("state", "used")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotPoolAttrs, gotIdleAttrs, gotUsedAttrs := poolStatsAttrs(tt.args.conf)
			if !reflect.DeepEqual(gotPoolAttrs, tt.wantPoolAttrs) {
				t.Errorf("poolStatsAttrs() gotPoolAttrs = %v, want %v", gotPoolAttrs, tt.wantPoolAttrs)
			}
			if !reflect.DeepEqual(gotIdleAttrs, tt.wantIdleAttrs) {
				t.Errorf("poolStatsAttrs() gotIdleAttrs = %v, want %v", gotIdleAttrs, tt.wantIdleAttrs)
			}
			if !reflect.DeepEqual(gotUsedAttrs, tt.wantUsedAttrs) {
				t.Errorf("poolStatsAttrs() gotUsedAttrs = %v, want %v", gotUsedAttrs, tt.wantUsedAttrs)
			}
		})
	}
}

func TestInstrumentMetricsRing(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	rdb := newTestRing("127.0.0.1:6379")
	defer rdb.Close()
	if err := InstrumentMetrics(rdb, WithMeterProvider(mp)); err != nil {
		t.Fatal(err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "db.client.connections.max" {
				return
			}
		}
	}
	t.Fatal("db.client.connections.max not reported for the ring shard")
}

// Test_poolStatsAttrs_race reproduces issue #3880: attribute.NewSet sorts and
// de-duplicates its input slice in place, so poolStatsAttrs mutates the shared
// conf.attrs backing array. That array is aliased by every metricsHook.attrs
// and read concurrently while MinIdleConns pre-warms connections in the
// background, producing a data race. Must be run with -race.
func Test_poolStatsAttrs_race(t *testing.T) {
	conf := newConfig()
	conf.attrs = append(conf.attrs,
		attribute.String("pool.name", "pool1"),
		attribute.String("foo1", "bar1"),
		attribute.String("foo2", "bar2"),
	)

	// A metricsHook aliases conf.attrs, mirroring addMetricsHook.
	mh := &metricsHook{attrs: conf.attrs}

	const n = 50
	var wg sync.WaitGroup
	wg.Add(2 * n)

	// Readers: mirror metricsHook.DialHook reading mh.attrs during a dial.
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			attrs := make([]attribute.KeyValue, 0, len(mh.attrs)+2)
			attrs = append(attrs, mh.attrs...)
			_ = attribute.NewSet(attrs...)
		}()
	}

	// Writers: registerClient calling poolStatsAttrs for each cluster node.
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			poolStatsAttrs(conf)
		}()
	}

	wg.Wait()
}

func TestMetricsHook_CustomAttributes(t *testing.T) {
	ctxKey := struct{}{}
	customAttrFn := func(ctx context.Context, cmds []redis.Cmder) []attribute.KeyValue {
		var attrs []attribute.KeyValue
		if val, ok := ctx.Value(ctxKey).(string); ok {
			attrs = append(attrs, attribute.String("custom", val))
		}
		if len(cmds) == 1 {
			attrs = append(attrs, attribute.String("command", cmds[0].Name()))
		} else if len(cmds) > 1 {
			attrs = append(attrs, attribute.Int("pipeline.len", len(cmds)))
		}
		return attrs
	}

	tests := []struct {
		name      string
		attrsFunc func(context.Context, []redis.Cmder) []attribute.KeyValue
		pipeline  bool
		wantAttrs []attribute.KeyValue
	}{
		{
			name:      "process hook with custom attributes",
			attrsFunc: customAttrFn,
			wantAttrs: []attribute.KeyValue{
				semconv.DBSystemRedis,
				attribute.String("type", "command"),
				attribute.String("status", "ok"),
				attribute.String("error_type", "none"),
				attribute.String("custom", "value"),
				attribute.String("command", "ping"),
			},
		},
		{
			name:      "pipeline hook with custom attributes",
			attrsFunc: customAttrFn,
			pipeline:  true,
			wantAttrs: []attribute.KeyValue{
				semconv.DBSystemRedis,
				attribute.String("type", "pipeline"),
				attribute.String("status", "ok"),
				attribute.String("error_type", "none"),
				attribute.String("custom", "value"),
				attribute.Int("pipeline.len", 2),
			},
		},
		{
			name:      "nil attributes func",
			attrsFunc: nil,
			wantAttrs: []attribute.KeyValue{
				semconv.DBSystemRedis,
				attribute.String("type", "command"),
				attribute.String("status", "ok"),
				attribute.String("error_type", "none"),
			},
		},
		{
			name: "built-in attributes take precedence",
			attrsFunc: func(ctx context.Context, cmds []redis.Cmder) []attribute.KeyValue {
				return []attribute.KeyValue{
					semconv.DBSystemKey.String("override"),
					attribute.String("status", "override"),
					attribute.String("custom", "value"),
				}
			},
			wantAttrs: []attribute.KeyValue{
				semconv.DBSystemRedis,
				attribute.String("type", "command"),
				attribute.String("status", "ok"),
				attribute.String("error_type", "none"),
				attribute.String("custom", "value"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

			conf := newConfig(WithAttributesFunc(tt.attrsFunc))
			meter := mp.Meter(instrumName)
			useTime, err := meter.Float64Histogram(
				"db.client.connections.use_time",
				metric.WithDescription("The time between borrowing a connection and returning it to the pool."),
				metric.WithUnit("ms"),
			)
			if err != nil {
				t.Fatalf("Float64Histogram: %v", err)
			}

			mh := &metricsHook{
				useTime:   useTime,
				attrs:     conf.attrs,
				attrsFunc: conf.attrsFunc,
			}

			ctx := context.WithValue(context.Background(), ctxKey, "value")
			if tt.pipeline {
				fn := mh.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
					return nil
				})
				if err := fn(ctx, []redis.Cmder{redis.NewCmd(ctx, "ping"), redis.NewCmd(ctx, "get", "k")}); err != nil {
					t.Fatalf("ProcessPipelineHook: %v", err)
				}
			} else {
				fn := mh.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
					return nil
				})
				if err := fn(ctx, redis.NewCmd(ctx, "ping")); err != nil {
					t.Fatalf("ProcessHook: %v", err)
				}
			}

			var rm metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &rm); err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if len(rm.ScopeMetrics) != 1 || len(rm.ScopeMetrics[0].Metrics) != 1 {
				t.Fatalf("unexpected metrics collected: %+v", rm.ScopeMetrics)
			}
			hist, ok := rm.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
			if !ok || len(hist.DataPoints) != 1 {
				t.Fatalf("unexpected histogram data: %#v", rm.ScopeMetrics[0].Metrics[0].Data)
			}
			wantSet := attribute.NewSet(tt.wantAttrs...)
			if !hist.DataPoints[0].Attributes.Equals(&wantSet) {
				t.Errorf("attributes = %v, want %v", hist.DataPoints[0].Attributes, wantSet)
			}
		})
	}
}
