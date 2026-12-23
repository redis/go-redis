package redis

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// BenchmarkCSCPipeTracking measures traffic on the pipeline pool with CSC off
// and on (pipeline-pool conns tracked OPTIN when on): plain Pipeline() of 10
// GETs, and single GETs through HD and FD autopipeliners. RunParallel with a
// pipeline pool of 4, so plain pipelines contend and may spill to the main
// pool; spill/op counts main-pool Gets per pipeline. Lower ns/op is better.
// Needs redis-server in PATH (a private server is started).
func BenchmarkCSCPipeTracking(b *testing.B) {
	addr := benchRedisServer(b)
	for _, csc := range []bool{false, true} {
		for _, load := range []string{"pipeline10", "hd", "fd"} {
			name := "csc=off/" + load
			if csc {
				name = "csc=on/" + load
			}
			b.Run(name, func(b *testing.B) {
				opt := &Options{
					Addr: addr, Protocol: 3, DisableIdentity: true, PoolSize: 16, PipelinePoolSize: 4,
					MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				}
				if csc {
					opt.ClientSideCacheConfig = &ClientSideCacheConfig{MaxEntries: 1 << 16}
				}
				c := NewClient(opt)
				defer c.Close()
				ctx := context.Background()
				keys := make([]string, 4096)
				for i := range keys {
					keys[i] = "pt:" + strconv.Itoa(i)
				}
				if err := c.Set(ctx, keys[0], "v", 0).Err(); err != nil {
					b.Fatal(err)
				}
				var ap *AutoPipeliner
				if load != "pipeline10" {
					var err error
					ap, err = c.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: load == "fd"})
					if err != nil {
						b.Fatal(err)
					}
					defer ap.Close()
				}
				var next atomic.Uint64
				main := c.connPool.Stats()
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						i := next.Add(1)
						if ap != nil {
							if err := ap.Get(ctx, keys[i%uint64(len(keys))]).Err(); err != nil && err != Nil {
								b.Error(err)
								return
							}
							continue
						}
						_, err := c.Pipelined(ctx, func(p Pipeliner) error {
							for j := uint64(0); j < 10; j++ {
								p.Get(ctx, keys[(i*10+j)%uint64(len(keys))])
							}
							return nil
						})
						if err != nil && err != Nil {
							b.Error(err)
							return
						}
					}
				})
				b.StopTimer()
				if load == "pipeline10" {
					after := c.connPool.Stats()
					gets := (after.Hits + after.Misses) - (main.Hits + main.Misses)
					b.ReportMetric(float64(gets)/float64(b.N), "spill/op")
				}
			})
		}
	}
}
