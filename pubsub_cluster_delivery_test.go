package redis

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/hashtag"
	"github.com/redis/go-redis/v9/internal/util"
)

type deliveryCluster struct {
	sub, publisher *ClusterClient
	nodes          []*Client
	channels       []string
}

func newDeliveryCluster(t *testing.T, protocol int) *deliveryCluster {
	t.Helper()
	nodes := newPrivateClusterNodes(t, protocol) // six owned redis-server processes with three primaries
	opts := &ClusterOptions{Protocol: protocol, ClientName: "delivery-subscriber"}
	for _, n := range nodes {
		opts.Addrs = append(opts.Addrs, n.Options().Addr)
	}
	sub := NewClusterClient(opts)
	t.Cleanup(func() { _ = sub.Close() })
	pubOpts := *opts
	pubOpts.ClientName = "delivery-publisher"
	pub := NewClusterClient(&pubOpts)
	t.Cleanup(func() { _ = pub.Close() })
	slots, err := nodes[0].ClusterSlots(t.Context()).Result()
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]string)
	for i := 0; i < 16384 && len(names) < 3; i++ {
		ch := fmt.Sprintf("delivery:{%d}", i)
		slot := hashtag.Slot(ch)
		for _, s := range slots {
			if slot >= s.Start && slot <= s.End && len(s.Nodes) > 0 {
				names[s.Nodes[0].Addr] = ch
				break
			}
		}
	}
	if len(names) != 3 {
		t.Fatalf("need three distinct primary owners, got %v", names)
	}
	f := &deliveryCluster{sub: sub, publisher: pub, nodes: nodes}
	// The fixture puts the three primaries first and their replicas in the same order.
	for _, n := range nodes[:3] {
		ch, ok := names[n.Options().Addr]
		if !ok {
			t.Fatalf("missing primary %s in topology: %v", n.Options().Addr, names)
		}
		f.channels = append(f.channels, ch)
	}
	t.Logf("verified channel owners: %v", names)
	return f
}

func subscribeDelivery(t *testing.T, c *ClusterClient, channels ...string) *PubSub {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ps := c.SSubscribe(t.Context(), channels...)
	t.Cleanup(func() { _ = ps.Close() })
	pending := slices.Clone(channels)
	for len(pending) > 0 {
		ev, err := ps.Receive(ctx)
		if err != nil {
			t.Fatalf("waiting for SSUBSCRIBE %v: %v", pending, err)
		}
		ack, ok := ev.(*Subscription)
		if !ok || ack.Kind != "ssubscribe" {
			t.Fatalf("unexpected subscribe event: %#v", ev)
		}
		idx := slices.Index(pending, ack.Channel)
		if idx < 0 {
			t.Fatalf("unexpected acknowledgement: %+v", ack)
		}
		pending = slices.Delete(pending, idx, idx+1)
	}
	return ps
}

func publishDelivery(ctx context.Context, l *util.PubSubDeliveryLedger, p PubSubCmdable, phase string, channels []string, n int) {
	for range n {
		for _, ch := range channels {
			id := l.Attempt(phase, ch)
			subscribers, err := p.SPublish(ctx, ch, id).Result()
			l.Result(id, subscribers, err)
		}
	}
}

// A final marker on each channel bounds draining: its subscription is FIFO on
// that shard. Duplicates before the marker count even after all IDs first arrived.
func checkDelivery(t *testing.T, ctx context.Context, l *util.PubSubDeliveryLedger, ps *PubSub, p PubSubCmdable, phase string, channels ...string) {
	t.Helper()
	pending := make(map[string]string)
	for _, ch := range channels {
		marker := ch + "/end-" + phase
		pending[ch] = marker
		if err := p.SPublish(ctx, ch, marker).Err(); err != nil {
			t.Fatalf("publish marker on %s: %v", ch, err)
		}
	}
	read, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for len(pending) > 0 {
		ev, err := ps.Receive(read)
		if err != nil {
			t.Errorf("%s waiting for end markers %v: %v", phase, pending, err)
			break
		}
		m, ok := ev.(*Message)
		if !ok {
			continue
		}
		if marker, ok := pending[m.Channel]; ok && m.Payload == marker {
			delete(pending, m.Channel)
			continue
		}
		l.Receive(m.Channel, m.Payload)
	}
	r := l.Report(phase)
	t.Logf("%s publications: %v", phase, l.Trace(phase))
	t.Logf("%s: %+v", phase, r)
	if !r.Complete() {
		t.Errorf("incomplete delivery in %s", phase)
	}
}

func TestShardedPubSubDelivery(t *testing.T) {
	for _, p := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", p), func(t *testing.T) {
			for _, tc := range []struct {
				name string
				run  func(*testing.T, *deliveryCluster)
			}{
				{"ThreeShards", testThreeShards}, {"SharedConnection", testSharedConnection}, {"SlotMigration", testSlotDelivery}, {"PrimaryFailover", testFailoverDelivery},
			} {
				t.Run(tc.name, func(t *testing.T) { tc.run(t, newDeliveryCluster(t, p)) })
			}
		})
	}
}

func testThreeShards(t *testing.T, f *deliveryCluster) {
	ps := subscribeDelivery(t, f.sub, f.channels...)
	var l util.PubSubDeliveryLedger
	publishDelivery(t.Context(), &l, f.publisher, "stable", f.channels, 5)
	checkDelivery(t, t.Context(), &l, ps, f.publisher, "stable", f.channels...)
}

// Inspect all client IDs so returning a de-subscribed socket to the ordinary
// pool cannot be mistaken for closing it. Admin and publisher have other names.
func subscriberIDs(t *testing.T, n *Client, pubsubOnly bool) []int64 {
	t.Helper()
	list, err := n.ClientList(t.Context()).Result()
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for line := range strings.Lines(list) {
		info, err := parseClientInfo(strings.TrimSpace(line))
		if err != nil {
			t.Fatalf("parse CLIENT LIST: %v", err)
		}
		if info.Name == "delivery-subscriber" && (!pubsubOnly || info.SSub > 0) {
			ids = append(ids, info.ID)
		}
	}
	return ids
}

func testSharedConnection(t *testing.T, f *deliveryCluster) {
	ctx := t.Context()
	ch := f.channels[0]
	other := ch + ":other" // same hash tag
	first := subscribeDelivery(t, f.sub, ch)
	second := subscribeDelivery(t, f.sub, other)
	n := f.nodes[0]
	ids := subscriberIDs(t, n, true)
	if len(ids) != 1 {
		t.Fatalf("want one physical subscription, got %v", ids)
	}
	if err := first.SUnsubscribe(ctx, ch); err != nil {
		t.Fatal(err)
	}
	clusterCSCLiveEventually(t, func() bool {
		counts, err := n.PubSubShardNumSub(ctx, ch, other).Result()
		return err == nil && counts[ch] == 0 && counts[other] == 1
	})
	if current := subscriberIDs(t, n, true); !slices.Equal(current, ids) {
		t.Fatalf("shared connection changed: %v -> %v", ids, current)
	}
	var l util.PubSubDeliveryLedger
	publishDelivery(ctx, &l, f.publisher, "remaining", []string{other}, 3)
	checkDelivery(t, ctx, &l, second, f.publisher, "remaining", other)
	if err := second.SUnsubscribe(ctx, other); err != nil {
		t.Fatal(err)
	}
	clusterCSCLiveEventually(t, func() bool { return !slices.Contains(subscriberIDs(t, n, false), ids[0]) })
}

func hasSlotOwner(ctx context.Context, node *Client, slot int, addr string) bool {
	slots, err := node.ClusterSlots(ctx).Result()
	if err != nil {
		return false
	}
	for _, s := range slots {
		if slot >= s.Start && slot <= s.End && len(s.Nodes) > 0 {
			return s.Nodes[0].Addr == addr
		}
	}
	return false
}

func testSlotDelivery(t *testing.T, f *deliveryCluster) {
	ctx := t.Context()
	ch := f.channels[0]
	channels := []string{ch}
	slot := hashtag.Slot(ch)
	ps := subscribeDelivery(t, f.sub, ch)
	var l util.PubSubDeliveryLedger
	publishDelivery(ctx, &l, f.publisher, "before", channels, 3)
	checkDelivery(t, ctx, &l, ps, f.publisher, "before", ch)
	src, dst := f.nodes[0], f.nodes[1]
	srcID, err := src.ClusterMyID(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	dstID, err := dst.ClusterMyID(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	setSlot := func(n *Client, state, id string) {
		t.Helper()
		if err := n.Do(ctx, "CLUSTER", "SETSLOT", slot, state, id).Err(); err != nil {
			t.Fatal(err)
		}
	}
	setSlot(dst, "IMPORTING", srcID)
	setSlot(src, "MIGRATING", dstID)
	publishDelivery(ctx, &l, f.publisher, "during", channels, 2)
	// The slot is empty of keys. Commit on the destination first, then inform
	// the other primaries, publishing between ownership changes.
	setSlot(dst, "NODE", dstID)
	publishDelivery(ctx, &l, f.publisher, "during", channels, 2)
	setSlot(src, "NODE", dstID)
	setSlot(f.nodes[2], "NODE", dstID)
	clusterCSCLiveEventually(t, func() bool {
		for _, n := range f.nodes[:3] {
			if !hasSlotOwner(ctx, n, slot, dst.Options().Addr) {
				return false
			}
		}
		return true
	})
	// A data command against the former owner must return a real MOVED. OSS
	// does not emit the Enterprise SMIGRATING/SMIGRATED maintenance pushes.
	addr, ok := IsMovedError(src.SPublish(ctx, ch, ch+"/redirect-probe").Err())
	if !ok || addr != dst.Options().Addr {
		t.Fatalf("expected MOVED to %s, got %q", dst.Options().Addr, addr)
	}
	// The slot has moved, but the subscription can still be in flight. Record
	// what an independent publisher sees immediately after topology convergence.
	converged := time.Now()
	publishDelivery(ctx, &l, dst, "handoff", channels, 6)

	// This private cluster has exactly one subscriber to ch. Its registration
	// on the destination marks recovery independently of any test message.
	t.Logf("waiting for the shard subscription to %q on %s", ch, dst.Options().Addr)
	clusterCSCLiveEventually(t, func() bool {
		counts, err := dst.PubSubShardNumSub(ctx, ch).Result()
		if err != nil {
			t.Fatalf("PUBSUB SHARDNUMSUB on %s: %v", dst.Options().Addr, err)
		}
		return counts[ch] == 1
	})
	t.Logf("observed subscription on the new owner %s after topology convergence", time.Since(converged))
	publishDelivery(ctx, &l, dst, "after", channels, 6)
	checkDelivery(t, ctx, &l, ps, dst, "after", ch)
	t.Logf("during: %+v; publications: %v", l.Report("during"), l.Trace("during"))
	t.Logf("handoff: %+v; publications: %v", l.Report("handoff"), l.Trace("handoff"))
}

func testFailoverDelivery(t *testing.T, f *deliveryCluster) {
	ctx := t.Context()
	ch := f.channels[0]
	slot := hashtag.Slot(ch)
	channels := []string{ch}
	ps := subscribeDelivery(t, f.sub, ch)
	var l util.PubSubDeliveryLedger
	publishDelivery(ctx, &l, f.publisher, "before", channels, 2)
	checkDelivery(t, ctx, &l, ps, f.publisher, "before", ch)
	primary, replica := f.nodes[0], f.nodes[3]
	clusterCSCLiveEventually(t, func() bool {
		info, err := replica.Info(ctx, "replication").Result()
		return err == nil && strings.Contains(info, "master_link_status:up")
	})
	// Stop the verified private primary, including its subscribed socket.
	if err := primary.ShutdownNoSave(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	clusterCSCLiveEventually(t, func() bool { return hasSlotOwner(ctx, f.nodes[1], slot, replica.Options().Addr) })
	// Failover recovery is eventual. Observe the automatic subscription on the
	// promoted primary independently of the identified verification messages.
	clusterCSCLiveEventually(t, func() bool {
		n, err := replica.PubSubShardNumSub(ctx, ch).Result()
		return err == nil && n[ch] == 1
	})
	publishDelivery(ctx, &l, replica, "recovered", channels, 5)
	checkDelivery(t, ctx, &l, ps, replica, "recovered", ch)
}
