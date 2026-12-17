package redis

import (
	"context"
	"testing"
)

func TestApplyMasterLookup(t *testing.T) {
	a := &masterSnapshot{gen: 0, addr: "a"}
	b := &masterSnapshot{gen: 1, addr: "b"}
	for _, tc := range []struct {
		name     string
		cur      *masterSnapshot
		seen     *masterSnapshot
		addr     string
		last     bool
		wantDial string
		wantOK   bool
		wantCur  string
	}{
		{"no switch during the lookup", a, a, "c", false, "c", true, "c"},
		{"no master known, none set during the lookup", nil, nil, "c", false, "c", true, "c"},
		{"a switch to the answer during the lookup", b, a, "b", false, "b", true, "b"},
		{"a switch during the lookup, the old master answered", b, a, "a", false, "", false, "b"},
		{"a switch during the lookup, another master answered", b, a, "c", false, "", false, "b"},
		{"a switch during the last lookup", b, a, "a", true, "b", true, "b"},
		{"a first master set during the lookup", a, nil, "c", false, "", false, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &sentinelFailover{opt: &FailoverOptions{MasterName: "m"}}
			if tc.cur != nil {
				c.master.Store(tc.cur)
				c.masterAddr = tc.cur.addr
			}
			dial, ok := c.applyMasterLookup(context.Background(), tc.addr, tc.seen, tc.last)
			if dial != tc.wantDial || ok != tc.wantOK {
				t.Errorf("applyMasterLookup = %q, %v, want %q, %v", dial, ok, tc.wantDial, tc.wantOK)
			}
			if _, addr := c.masterState(); addr != tc.wantCur || c.masterAddr != tc.wantCur {
				t.Errorf("master = %q (masterAddr %q), want %q", addr, c.masterAddr, tc.wantCur)
			}
		})
	}
}

func TestSwitchMasterLockedCountsSwitches(t *testing.T) {
	c := &sentinelFailover{opt: &FailoverOptions{MasterName: "m"}}
	ctx := context.Background()
	for i, tc := range []struct {
		addr string
		gen  uint64
	}{{"a", 0}, {"b", 1}, {"b", 1}, {"a", 2}, {"c", 3}} {
		c.switchMasterLocked(ctx, tc.addr)
		if gen, addr := c.masterState(); gen != tc.gen || addr != tc.addr {
			t.Errorf("after switch %d to %q: gen %d, master %q; want gen %d", i, tc.addr, gen, addr, tc.gen)
		}
	}
}
