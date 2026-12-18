package redis

import (
	"context"
	"sync/atomic"
	"testing"
)

// ClusterClient.CSCStats sums every counter of its node clients, including
// the write-barrier counters.
func TestClusterCSCStatsSumsAllCounters(t *testing.T) {
	var callsA, callsB atomic.Int32
	a := newClusterCSCTestServer(t, clusterCSCTestReply(&callsA))
	b := newClusterCSCTestServer(t, clusterCSCTestReply(&callsB))
	c := NewClusterClient(clusterCSCTestOptions(func() []ClusterSlot {
		return []ClusterSlot{
			{Start: 0, End: 8191, Nodes: []ClusterNode{{Addr: a, ID: "A"}}},
			{Start: 8192, End: 16383, Nodes: []ClusterNode{{Addr: b, ID: "B"}}},
		}
	}))
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()
	ca, err := c.MasterForKey(ctx, "{bar}:k")
	if err != nil {
		t.Fatal(err)
	}
	cb, err := c.MasterForKey(ctx, "{foo}:k")
	if err != nil {
		t.Fatal(err)
	}
	la, okA := ca.csc.(*LocalCache)
	lb, okB := cb.csc.(*LocalCache)
	if !okA || !okB || la == lb {
		t.Fatal("nodes do not have their own LocalCache")
	}
	la.barrier.bypasses.Add(2)
	lb.barrier.bypasses.Add(3)
	la.barrier.flushes.Add(5)
	lb.barrier.flushes.Add(7)
	la.shards[0].pendingRefused.Add(4)
	lb.shards[0].pendingRefused.Add(6)
	got := c.CSCStats()
	if got.WriteBarrierBypasses != 5 || got.WriteBarrierFlushes != 12 || got.PendingLimitBypasses != 10 {
		t.Fatalf("cluster stats %+v: want 5 bypasses, 12 flushes, 10 pending-limit bypasses", got)
	}
}
