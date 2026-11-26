package redis

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// F2: a raw command with no metadata registers every argument as a key
// instead of flushing the cache.
func TestAPCSC_G3_RawUnknownSuperset(t *testing.T) {
	for _, m := range apBarrierModes {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")
			primeCached(t, c, "other", "o")

			s.HoldReplies(faultCmd("mymod.set"), true)
			applied := s.Executed(faultCmd("mymod.set"))
			done := make(chan error, 1)
			go func() { done <- ap.Do(ctx, "mymod.set", "k", "v2").Err() }()
			waitClosed(t, applied, "MYMOD.SET applied")

			if n := c.CSCStats().WriteBarrierFlushes; n != 0 {
				t.Fatalf("unknown command flushed the cache (%d)", n)
			}
			h := c.CSCStats().Hits
			if v := c.Get(ctx, "other").Val(); v != "o" || c.CSCStats().Hits != h+1 {
				t.Fatal("unrelated key lost its entry")
			}
			// The fake server does not apply MYMOD.SET, so k keeps v1.
			assertUncachedRead(t, c, "k", "v1")
			s.ReleaseReplies()
			if err := waitErr(t, done); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
		})
	}
}

// F9: writes made inside AutoPipeliner.Watch register, both direct Tx
// commands and the MULTI/EXEC batch.
func TestAPCSC_G3_Watch(t *testing.T) {
	cases := []struct {
		name string
		hold faultMatch
		fn   func(ctx context.Context, tx *Tx) error
	}{
		{"direct", faultCmd("set", "k"), func(ctx context.Context, tx *Tx) error {
			return tx.Set(ctx, "k", "v2", 0).Err()
		}},
		{"TxPipelined", faultCmd("exec"), func(ctx context.Context, tx *Tx) error {
			_, err := tx.TxPipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		}},
	}
	for _, m := range apBarrierModes {
		for _, tc := range cases {
			t.Run(m.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				s := newCSCFaultServer(t)
				c, lc := newBarrierTestClient(t, s)
				ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
				primeCached(t, c, "k", "v1")

				s.HoldReplies(tc.hold, true)
				applied := s.Executed(tc.hold)
				done := make(chan error, 1)
				go func() {
					done <- ap.Watch(ctx, func(tx *Tx) error { return tc.fn(ctx, tx) }, "k")
				}()
				waitClosed(t, applied, "write applied")
				if lc.barrier.pendingTotal() == 0 {
					t.Fatal("Watch write is not registered")
				}
				assertUncachedRead(t, c, "k", "v2")
				s.ReleaseReplies()
				if err := waitErr(t, done); err != nil {
					t.Fatal(err)
				}
				waitReleased(t, lc)
				assertCachedRead(t, c, "k", "v2")
			})
		}
	}
}

// A reused command inside a Watch transaction settles its ticket against the
// current execution: a timeout keeps the key dirty for the hold even when the
// command still carries a Redis error from an earlier use.
func TestAPCSC_G3_WatchReusedCmdTimeout(t *testing.T) {
	m := apBarrierModes[0]
	ctx := context.Background()
	s := newCSCFaultServer(t)
	c, lc := newBarrierTestClient(t, s, func(o *Options) {
		o.ReadTimeout = 100 * time.Millisecond
		o.MaintNotificationsConfig.RelaxedTimeout = 100 * time.Millisecond // hold = 1s
	})
	ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
	primeCached(t, c, "k", "v1")

	cmd := NewStatusCmd(ctx, "set", "k", "v2")
	cmd.SetErr(proto.RedisError("ERR an earlier failure"))
	s.HoldReplies(faultCmd("set", "k"), true)
	var pending int64
	err := ap.Watch(ctx, func(tx *Tx) error {
		err := tx.Process(ctx, cmd)
		pending = lc.barrier.pendingTotal()
		return err
	}, "k")
	s.ReleaseReplies()
	if err == nil {
		t.Fatal("the held SET did not time out")
	}
	if pending == 0 {
		t.Fatalf("timed-out write (%v) released its barrier at once; want the hold", err)
	}
	barrierWaitFor(t, cscWriteHold(c.opt)+2*time.Second, func() bool { return lc.barrier.pendingTotal() == 0 })
}
