package redis

import (
	"context"
	"testing"
)

// Half-duplex autopipeliners keep master's cache reads on a standalone
// client with the built-in cache. A lone cacheable read (solo dispatch) runs
// through Process and hits; a WithCache read diverts to Process on the
// blocking face and on Unordered, and rides the pipe uncached on the ordered
// async face. Only a key with a pending own write is refused (covered by
// TestAPCSC_SoloAndMarkedHoles).
func TestHDCSC_ReadsAsMaster(t *testing.T) {
	for _, tc := range []struct {
		name      string
		async     bool
		unordered bool
		markedHit bool
	}{
		{"blocking", false, false, true},
		{"async", true, false, false},
		{"unordered", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, apBarrierMode{async: tc.async},
				AutoPipelineOptions{Unordered: tc.unordered})
			primeCached(t, c, "k", "v")

			h := c.CSCStats().Hits
			if v := ap.Get(ctx, "k").Val(); v != "v" {
				t.Fatalf("solo GET = %q", v)
			}
			if c.CSCStats().Hits != h+1 {
				t.Fatal("solo dispatch did not hit the cache (master behavior)")
			}

			h = c.CSCStats().Hits
			gets := s.Count("get")
			if v := ap.Get(WithCache(ctx), "k").Val(); v != "v" {
				t.Fatalf("marked GET = %q", v)
			}
			hit := c.CSCStats().Hits == h+1
			if hit != tc.markedHit {
				t.Fatalf("marked GET hit=%v, want %v", hit, tc.markedHit)
			}
			if !hit && s.Count("get") != gets+1 {
				t.Fatal("uncached marked GET did not reach the server")
			}
		})
	}
}
