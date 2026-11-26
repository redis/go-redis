package redis

import (
	"context"
	"testing"
)

// A MultiDB FD child runs on a standalone member *Client, but MultiDB keeps
// its existing cache behavior: the child registers no writes with the
// member's write barrier, so a write through MultiDB neither deletes nor
// dirties the member's cached entries.
func TestMultiDBFullDuplexChildHasNoWriteBarrier(t *testing.T) {
	requireLocalRedis(t)
	cscMember := func(weight float64) MultiDBClientConfig {
		m := member(internalTestRedisAddr(), weight)
		m.Options.Protocol = 3
		m.Options.ClientSideCacheConfig = &ClientSideCacheConfig{MaxEntries: 128}
		return m
	}
	mdb := newFDTestMultiDB(t, cscMember(0.75), cscMember(0.5))
	ctx := context.Background()
	for _, async := range []bool{false, true} {
		var ap *AutoPipeliner
		var err error
		if async {
			ap, err = mdb.AsyncAutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
		} else {
			ap, err = mdb.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
		}
		if err != nil {
			t.Fatalf("async=%v: %v", async, err)
		}
		if ap.mdbFD == nil {
			t.Fatalf("async=%v: full duplex not engaged", async)
		}
		db := mdb.core.dbByID(0)
		lc, ok := db.c.csc.(*LocalCache)
		if !ok {
			t.Fatalf("async=%v: member has no LocalCache", async)
		}
		before := lc.barrier.registrations()
		if err := ap.Set(ctx, "mdbfd:csc:k", "v", 0).Err(); err != nil {
			t.Fatalf("async=%v: Set: %v", async, err)
		}
		child, _ := ap.mdbFD.childFor(db)
		if child == nil || child.fd == nil {
			t.Fatalf("async=%v: active member has no FD child", async)
		}
		if child.cscWrites != nil {
			t.Fatalf("async=%v: MultiDB FD child registers writes with the member's barrier", async)
		}
		if got := lc.barrier.registrations(); got != before {
			t.Fatalf("async=%v: member barrier registrations %d -> %d after a MultiDB write", async, before, got)
		}
		_ = ap.Close()
	}
}
