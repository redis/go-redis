package redis

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// Design A against a real server (private redis-server from PATH): publish,
// hit, foreign write seen through the idle probe, own write, and the first
// re-read after an own write stored (stream-order exemption).
func TestFDCSC_RealServer(t *testing.T) {
	srv := tsrvStart(t)
	for _, async := range []bool{false, true} {
		t.Run(map[bool]string{false: "blocking", true: "async"}[async], func(t *testing.T) {
			ctx := context.Background()
			c := NewClient(&Options{
				Addr: srv.addr, Protocol: 3, DisableIdentity: true,
				ClientSideCacheConfig:    &ClientSideCacheConfig{MaxEntries: 1000},
				MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
			})
			defer c.Close()
			lc := c.csc.(*LocalCache)
			defer assertNoInProgress(t, lc)
			other := NewClient(&Options{Addr: srv.addr, Protocol: 3, DisableIdentity: true})
			defer other.Close()
			k := tsrvKey(t, "fdcsc")
			other.Set(ctx, k, "v1", 0)
			var ap *AutoPipeliner
			var err error
			o := &AutoPipelineOptions{FullDuplex: true, FullDuplexIdleTimeout: time.Hour}
			if async {
				ap, err = c.AsyncAutoPipelineWithOptions(o)
			} else {
				ap, err = c.AutoPipelineWithOptions(o)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer ap.Close()
			hits := func() uint64 { return c.CSCStats().Hits }
			if v := ap.Get(ctx, k).Val(); v != "v1" {
				t.Fatal(v)
			}
			h := hits()
			if v := ap.Get(ctx, k).Val(); v != "v1" || hits() != h+1 {
				t.Fatal("second read not a hit", v)
			}
			other.Set(ctx, k, "v2", 0)
			time.Sleep(50 * time.Millisecond) // > idle probe interval
			if v := ap.Get(ctx, k).Val(); v != "v2" {
				t.Fatalf("stale %q after a foreign write on an idle pipe", v)
			}
			if err := ap.Set(ctx, k, "v3", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if v := ap.Get(ctx, k).Val(); v != "v3" {
				t.Fatalf("own write: %q", v)
			}
			h = hits()
			if v := ap.Get(ctx, k).Val(); v != "v3" || hits() != h+1 {
				t.Fatalf("first re-read after an own write was not stored (v=%q)", v)
			}
		})
	}
}
