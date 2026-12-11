package redis

import (
	"context"
	"errors"
	"testing"
)

// A cache hit on a canceled or expired context returns the context error, as
// the plain client's cached path does, on both faces.
func TestFDCSC_HitHonorsContext(t *testing.T) {
	for _, m := range fdCSCModes[:2] {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			newForeignClient(t, s).Set(ctx, "k", "v", 0)
			c, _ := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
			_ = ap.Get(ctx, "k").Val() // stored
			h := c.CSCStats().Hits
			if v := ap.Get(ctx, "k").Val(); v != "v" || c.CSCStats().Hits != h+1 {
				t.Fatal("not cached")
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			for _, cctx := range []context.Context{canceled, WithCache(canceled)} {
				v, err := ap.Get(cctx, "k").Result()
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("hit on a canceled context: %q, %v; want context.Canceled", v, err)
				}
			}
		})
	}
}

// fdCSCErrHook records cmd.Err() as seen right after next returns.
type fdCSCErrHook struct{ seen []error }

func (h *fdCSCErrHook) DialHook(next DialHook) DialHook { return next }
func (h *fdCSCErrHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		err := next(ctx, cmd)
		h.seen = append(h.seen, cmd.Err())
		return err
	}
}

func (h *fdCSCErrHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// A negative-cache hit (cached nil) sets cmd.Err() to Nil before control
// returns to the hook chain, like a miss does.
func TestFDCSC_NegativeHitErrVisibleToHooks(t *testing.T) {
	for _, m := range fdCSCModes[:1] { // hooks run on the blocking face's caller goroutine
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newFDCSCClient(t, s)
			h := &fdCSCErrHook{}
			c.AddHook(h)
			ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
			if err := ap.Get(ctx, "missing").Err(); !errors.Is(err, Nil) {
				t.Fatalf("miss: %v", err)
			}
			hits := c.CSCStats().Hits
			if err := ap.Get(ctx, "missing").Err(); !errors.Is(err, Nil) {
				t.Fatalf("hit: %v", err)
			}
			if c.CSCStats().Hits != hits+1 {
				t.Fatal("second read was not a hit")
			}
			last := h.seen[len(h.seen)-1]
			if !errors.Is(last, Nil) {
				t.Fatalf("hook saw cmd.Err() = %v after next on a negative hit; want redis.Nil", last)
			}
		})
	}
}

// A write through any pipeline entry point of the FD autopipeliner deletes
// the cached entry before it is sent: the next FD read never returns the old
// value, even with the invalidation push held.
func TestFDCSC_PipelineWriteThenRead(t *testing.T) {
	writes := map[string]func(ctx context.Context, ap *AutoPipeliner) error{
		"FDPipelined": func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.FDPipelined(ctx, []Cmder{NewStatusCmd(ctx, "set", "k", "v2")})
		},
		"Pipelined": func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.Pipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		},
		"TxPipelined": func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.TxPipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		},
	}
	for _, m := range fdCSCModes[:2] {
		for name, write := range writes {
			t.Run(m.name+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				s := newCSCFaultServer(t)
				newForeignClient(t, s).Set(ctx, "k", "v1", 0)
				c, _ := newFDCSCClient(t, s)
				ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
				_ = ap.Get(ctx, "k").Val()
				h := c.CSCStats().Hits
				if v := ap.Get(ctx, "k").Val(); v != "v1" || c.CSCStats().Hits != h+1 {
					t.Fatal("not cached")
				}
				s.HoldPushes(func(*faultConn) bool { return true })
				if err := write(ctx, ap); err != nil {
					t.Fatal(err)
				}
				if v := ap.Get(ctx, "k").Val(); v != "v2" {
					t.Fatalf("read after the %s write = %q, want v2", name, v)
				}
				s.ReleasePushes()
			})
		}
	}
}

// An error reply read raw (RawCmd) is not stored: after access is granted
// the next read reaches the server. A nil reply stays cacheable.
func TestFDCSC_RawErrorReplyNotCached(t *testing.T) {
	for _, m := range fdCSCModes[:2] {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			newForeignClient(t, s).Set(ctx, "k", "v", 0)
			c, lc := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
			s.Override(faultOnPipe(faultCmd("get", "k")), "-NOPERM no permissions to access the 'k' key\r\n", true)
			first := NewRawCmd(ctx, "get", "k")
			_ = ap.Process(ctx, first)
			if v, err := first.Result(); err != nil || len(v) == 0 || v[0] != '-' {
				t.Fatalf("first read: %q, %v; want the raw error reply", v, err)
			}
			if fdCached(lc, c, NewRawCmd(ctx, "get", "k")) {
				t.Fatal("the error reply was stored")
			}
			gets := s.Count("get")
			second := NewRawCmd(ctx, "get", "k")
			_ = ap.Process(ctx, second)
			if v, _ := second.Result(); string(v) != "$1\r\nv\r\n" {
				t.Fatalf("second read: %q, want the value from the server", v)
			}
			if s.Count("get") != gets+1 {
				t.Fatal("second read did not reach the server")
			}

			// A nil reply is still cached.
			_ = ap.Get(ctx, "missing").Err()
			hits := c.CSCStats().Hits
			if err := ap.Get(ctx, "missing").Err(); err != Nil || c.CSCStats().Hits != hits+1 {
				t.Fatalf("nil reply not served from the cache: %v", err)
			}
		})
	}
}
