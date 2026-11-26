package redis

import (
	"context"
	"strconv"
	"strings"
	"testing"
)

// faultGetWire reports, for every GET of key the server executed, whether the
// previous command on the same conn was CLIENT CACHING YES, and the conns
// that ran those GETs.
func faultGetWire(s *cscFaultServer, key string) (prefixed, plain int, conns map[int]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	conns = make(map[int]bool)
	prev := make(map[string]string)
	for _, e := range s.execLog {
		id, cmd, _ := strings.Cut(e, ":")
		if strings.EqualFold(cmd, "get "+key) {
			if strings.EqualFold(prev[id], "client caching yes") {
				prefixed++
			} else {
				plain++
			}
			n, _ := strconv.Atoi(id)
			conns[n] = true
		}
		prev[id] = cmd
	}
	return prefixed, plain, conns
}

// The FD read path follows the client's tracking mode and ClientSideCacheable
// (an unmarked read is cached in PLAIN and OPT-OUT, not in OPT-IN; the
// predicate decides unmarked reads in every mode; WithCache always caches,
// WithoutCache never does). On the wire the pipe conns are OPT-IN in every
// mode and only admitted reads carry CLIENT CACHING YES.
func TestFDCSC_TrackingModeWire(t *testing.T) {
	for _, mode := range []TrackingMode{TrackingModePlain, TrackingModeOptIn, TrackingModeOptOut} {
		for _, pred := range []bool{false, true} {
			for _, m := range fdCSCModes[:2] {
				name := mode.String() + "/pred=" + map[bool]string{false: "nil", true: "set"}[pred] + "/" + m.name
				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					s := newCSCFaultServer(t)
					f := newForeignClient(t, s)
					for _, k := range []string{"u", "np", "wc", "wo"} {
						f.Set(ctx, k, "v-"+k, 0)
					}
					c, lc := newFDCSCClient(t, s, func(o *Options) {
						o.ClientSideCacheTrackingMode = mode
						if pred {
							o.ClientSideCacheable = func(_ string, keys []string) bool {
								return !strings.HasPrefix(keys[0], "np")
							}
						}
					})
					ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})

					unmarked := mode != TrackingModeOptIn
					cases := []struct {
						key    string
						ctx    context.Context
						cached bool
					}{
						{"u", ctx, unmarked || pred},
						{"np", ctx, unmarked && !pred},
						{"wc", WithCache(ctx), true},
						{"wo", WithoutCache(ctx), false},
					}
					for _, tc := range cases {
						for i := 0; i < 2; i++ {
							hits := c.CSCStats().Hits
							if v, err := ap.Get(tc.ctx, tc.key).Result(); err != nil || v != "v-"+tc.key {
								t.Fatalf("%s read %d: %q %v", tc.key, i, v, err)
							}
							hit := c.CSCStats().Hits > hits
							if want := tc.cached && i == 1; hit != want {
								t.Fatalf("%s read %d: hit=%v, want %v", tc.key, i, hit, want)
							}
						}
						if got := fdCached(lc, c, fdGet(tc.ctx, tc.key)); got != tc.cached {
							t.Fatalf("%s: stored=%v, want %v", tc.key, got, tc.cached)
						}
						prefixed, plain, conns := faultGetWire(s, tc.key)
						wantPrefixed, wantPlain := 0, 2
						if tc.cached {
							wantPrefixed, wantPlain = 1, 0
						}
						if prefixed != wantPrefixed || plain != wantPlain {
							t.Fatalf("%s on the wire: %d prefixed, %d plain GETs; want %d, %d",
								tc.key, prefixed, plain, wantPrefixed, wantPlain)
						}
						modes := s.TrackModes()
						for id := range conns {
							if tm, open := modes[id]; open && tm != "optin" {
								t.Fatalf("%s ran on conn %d tracking %q, want optin", tc.key, id, tm)
							}
						}
					}
				})
			}
		}
	}
}
