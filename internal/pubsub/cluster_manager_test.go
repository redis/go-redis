package pubsub

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

// fakeCluster is a set of fake servers keyed by node addr, plus the
// slot-owner table the manager's ResolveOwners hook reads. The empty
// addr (the broadcast connection) dials the broadcast server.
type fakeCluster struct {
	mu     sync.Mutex
	nodes  map[string]*fakeServer
	owners map[string]string // shard channel => owning node addr

	broadcast *fakeServer
	reloads   chan struct{}
	// onDial, when set, observes every NewConn call before the dial.
	onDial func(ctx context.Context, addr string)
	// resolveGate, when set, parks every ResolveOwners call (after
	// signaling resolveHit) until the gate is closed — how a test holds
	// a handle's operation lock mid-operation.
	resolveGate chan struct{}
	resolveHit  chan struct{}
}

func newFakeCluster(addrs ...string) *fakeCluster {
	c := &fakeCluster{
		nodes:      make(map[string]*fakeServer, len(addrs)),
		owners:     make(map[string]string),
		broadcast:  newFakeServer(),
		reloads:    make(chan struct{}, 64),
		resolveHit: make(chan struct{}, 16),
	}
	c.broadcast.autoConfirm = true
	for _, addr := range addrs {
		srv := newFakeServer()
		srv.autoConfirm = true
		c.nodes[addr] = srv
	}
	return c
}

// own assigns the owner of a shard channel.
func (c *fakeCluster) own(ch, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.owners[ch] = addr
}

// fakeCluster implements ClusterHooks: the fake servers are its nodes.
var _ ClusterHooks = (*fakeCluster)(nil)

func (c *fakeCluster) NewConn(ctx context.Context, addr string) (*pool.Conn, error) {
	c.mu.Lock()
	onDial := c.onDial
	c.mu.Unlock()
	if onDial != nil {
		onDial(ctx, addr)
	}
	if addr == "" {
		return c.broadcast.dial(ctx, addr)
	}
	c.mu.Lock()
	srv := c.nodes[addr]
	c.mu.Unlock()
	if srv == nil {
		return nil, errors.New("fake cluster: unknown node " + addr)
	}
	return srv.dial(ctx, addr)
}

func (c *fakeCluster) CloseConn(cn *pool.Conn) error { return cn.Close() }

func (c *fakeCluster) ProcessPush(context.Context, string, *pool.Conn, *proto.Reader) error {
	return nil
}

func (c *fakeCluster) IsBadConn(err error, allowTimeout bool, _ string) bool {
	return testIsBadConn(err, allowTimeout)
}

func (c *fakeCluster) ShouldReplaceConn(cn *pool.Conn) bool { return testShouldHandoff(cn) }

func (c *fakeCluster) ResolveAddress(prev *pool.Conn, current string) string {
	return testResolveHandoff(prev, current)
}

// ResolveOwners mirrors the cluster client's sticky resolve: a channel
// stays where it is while that node still owns it.
func (c *fakeCluster) ResolveOwners(_ context.Context, channels []string, current map[string]string) (map[string]map[string]struct{}, error) {
	c.mu.Lock()
	gate := c.resolveGate
	c.mu.Unlock()
	if gate != nil {
		select {
		case c.resolveHit <- struct{}{}:
		default:
		}
		<-gate
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	groups := make(map[string]map[string]struct{})
	for _, ch := range channels {
		owner, ok := c.owners[ch]
		if !ok {
			return nil, errors.New("fake cluster: no owner for " + ch)
		}
		if cur, placed := current[ch]; placed && cur == owner {
			owner = cur
		}
		if groups[owner] == nil {
			groups[owner] = make(map[string]struct{})
		}
		groups[owner][ch] = struct{}{}
	}
	return groups, nil
}

// setResolveGate arms (or, with nil, disarms) the resolve gate. Closing
// the gate channel releases every parked and future resolve.
func (c *fakeCluster) setResolveGate(gate chan struct{}) {
	c.mu.Lock()
	c.resolveGate = gate
	c.mu.Unlock()
}

// waitResolveHit blocks until a resolve parks at the gate.
func (c *fakeCluster) waitResolveHit(t *testing.T) {
	t.Helper()
	select {
	case <-c.resolveHit:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a resolve to reach the gate")
	}
}

func (c *fakeCluster) RequestReload() {
	select {
	case c.reloads <- struct{}{}:
	default:
	}
}

func (c *fakeCluster) waitReload(t *testing.T) {
	t.Helper()
	select {
	case <-c.reloads:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a reload request")
	}
}

func newTestClusterManager(t *testing.T, c *fakeCluster) *ClusterManager {
	t.Helper()
	m := NewClusterManager(testConfig(""), c)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// recvSubscription receives the next subscription confirmation from an
// all-events channel, skipping anything else.
func recvSubscription(t *testing.T, ch <-chan any) *Subscription {
	t.Helper()
	for {
		if sub, ok := recvEvent(t, ch).(*Subscription); ok {
			return sub
		}
	}
}

// TestClusterSSubscribeRoutesByOwner pins the core routing: shard
// channels go to their owning node's connection (one connection per
// node), and messages from every node land on the one composite
// stream, with the composite's own running Count on confirmations.
func TestClusterSSubscribeRoutesByOwner(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	m := newTestClusterManager(t, c)

	h := m.NewHandle()
	events := h.ChannelWithSubscriptions()
	if _, err := h.SSubscribe(ctx, "a", "b"); err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "b")

	// Two confirmations, counted across both nodes: 1 then 2, whichever
	// node answers first.
	var counts []int
	for range 2 {
		counts = append(counts, recvSubscription(t, events).Count)
	}
	slices.Sort(counts)
	if !slices.Equal(counts, []int{1, 2}) {
		t.Fatalf("confirmation counts = %v, want [1 2]", counts)
	}

	n1.sendMessage(t, "smessage", "a", "from-n1")
	n2.sendMessage(t, "smessage", "b", "from-n2")
	var got []string
	for range 2 {
		msg := recvEvent(t, events).(*Message)
		got = append(got, msg.Channel+"="+msg.Payload)
	}
	slices.Sort(got)
	if want := []string{"a=from-n1", "b=from-n2"}; !slices.Equal(got, want) {
		t.Fatalf("messages = %v, want %v", got, want)
	}

	_, _, schannels := h.Subscriptions()
	slices.Sort(schannels)
	if !slices.Equal(schannels, []string{"a", "b"}) {
		t.Fatalf("Subscriptions shard channels = %v, want [a b]", schannels)
	}
}

// TestClusterSubscribeUsesBroadcast pins that regular and pattern
// subscriptions share the one broadcast connection, and that a manager-
// level Subscribe hands out a composite handle (so a later SSubscribe on
// it is slot-routed, not sent down the broadcast connection).
func TestClusterSubscribeUsesBroadcast(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("s", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	bc := c.broadcast.waitDial(t)
	bc.expectCmd(t, "subscribe", "ch")
	if _, err := h.PSubscribe(ctx, "p*"); err != nil {
		t.Fatalf("PSubscribe: %v", err)
	}
	bc.expectCmd(t, "psubscribe", "p*")

	if _, err := h.SSubscribe(ctx, "s"); err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	c.nodes["n1:6379"].waitDial(t).expectCmd(t, "ssubscribe", "s")
	bc.expectNoCmd(t, 50*time.Millisecond)

	msgs := h.Channel()
	bc.sendMessage(t, "message", "ch", "hello")
	if msg := recvMsg(t, msgs); msg.Channel != "ch" || msg.Payload != "hello" {
		t.Fatalf("message = %v", msg)
	}

	channels, patterns, schannels := h.Subscriptions()
	if !slices.Equal(channels, []string{"ch"}) || !slices.Equal(patterns, []string{"p*"}) || !slices.Equal(schannels, []string{"s"}) {
		t.Fatalf("Subscriptions = %v %v %v", channels, patterns, schannels)
	}
}

// TestClusterRerouteMovesChannel pins the re-route sweep: after the
// owner of a shard channel changes, the sweep subscribes on the new
// owner first, releases the channel on the old one, and prunes the
// emptied node's connection. The consumer sees the resubscription with
// an unchanged Count, and no unsubscribe: the composite never lost the
// channel.
func TestClusterRerouteMovesChannel(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	if sub := recvSubscription(t, events); sub.Kind != "ssubscribe" || sub.Count != 1 {
		t.Fatalf("first confirmation = %v (count %d)", sub, sub.Count)
	}

	// Nothing to move while the owner is unchanged.
	m.rerouteShards(ctx)
	n1.expectNoCmd(t, 50*time.Millisecond)

	c.own("a", "n2:6379")
	m.ScheduleReroute()
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "a")
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.expectClosed(t) // emptied part closed, node manager pruned

	if sub := recvSubscription(t, events); sub.Kind != "ssubscribe" || sub.Channel != "a" || sub.Count != 1 {
		t.Fatalf("resubscription = %v (count %d), want ssubscribe a with count 1", sub, sub.Count)
	}
	n2.sendMessage(t, "smessage", "a", "after-move")
	switch ev := recvEvent(t, events).(type) {
	case *Message:
		if ev.Payload != "after-move" {
			t.Fatalf("message = %v", ev)
		}
	default:
		t.Fatalf("event after the move = %T %v, want the message (no sunsubscribe)", ev, ev)
	}

	_, _, schannels := h.Subscriptions()
	if !slices.Equal(schannels, []string{"a"}) {
		t.Fatalf("Subscriptions shard channels = %v, want [a]", schannels)
	}
}

// TestClusterRerouteJoinsExistingPart pins that a channel moving to a
// node the handle already has a part on joins that part (one
// connection per node), and that a channel whose owner is unknown
// stays desired-but-unplaced until a sweep can place it.
func TestClusterRerouteJoinsExistingPart(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a", "b")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "b")

	// An unresolvable channel is recorded as intent and reported; the
	// manager asks for the reload whose sweep retries it.
	if _, err := h.SSubscribe(ctx, "c"); err == nil {
		t.Fatal("SSubscribe of a channel with no owner succeeded")
	}
	c.waitReload(t)
	_, _, schannels := h.Subscriptions()
	slices.Sort(schannels)
	if !slices.Equal(schannels, []string{"a", "b", "c"}) {
		t.Fatalf("Subscriptions shard channels = %v, want [a b c]", schannels)
	}

	c.own("a", "n2:6379")
	c.own("c", "n2:6379")
	m.rerouteShards(ctx)
	// Both land on n2's existing connection (one SSUBSCRIBE per hash
	// slot, in sorted-name order).
	n2.expectCmd(t, "ssubscribe", "a")
	n2.expectCmd(t, "ssubscribe", "c")
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.expectClosed(t)
	select {
	case <-c.nodes["n2:6379"].dialCh:
		t.Fatal("a second connection to n2 was dialed")
	case <-time.After(50 * time.Millisecond):
	}
}

// TestClusterSUnsubscribePrunes pins that releasing a node's last shard
// channel detaches that node's part once the unsubscribe confirmation
// came through — the consumer still receives it — closing the
// connection and pruning the node manager, through the handle and
// through the manager-wide SUnsubscribe alike; a later subscribe on
// that node dials afresh.
func TestClusterSUnsubscribePrunes(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a", "b")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "b")
	recvSubscription(t, events)
	recvSubscription(t, events)

	if err := h.SUnsubscribe(ctx, "a"); err != nil {
		t.Fatalf("SUnsubscribe: %v", err)
	}
	n1.expectCmd(t, "sunsubscribe", "a")
	if sub := recvSubscription(t, events); sub.Kind != "sunsubscribe" || sub.Channel != "a" || sub.Count != 1 {
		t.Fatalf("confirmation = %v (count %d), want sunsubscribe a with count 1", sub, sub.Count)
	}
	// The emptied part is detached and its node manager pruned.
	n1.expectClosed(t)
	waitNodeManagerGone(t, m, "n1:6379")
	if parts, _ := h.(*clusterShardHandle).openParts(); len(parts) != 1 {
		t.Fatalf("parts after the unsubscribe = %d, want 1 (n2)", len(parts))
	}

	// Subscribing on that node again dials it afresh.
	if _, err := h.SSubscribe(ctx, "a"); err != nil {
		t.Fatalf("SSubscribe again: %v", err)
	}
	n1b := c.nodes["n1:6379"].waitDial(t)
	n1b.expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, events)

	// A manager-wide SUnsubscribe of everything releases both and prunes.
	if err := m.SUnsubscribe(ctx); err != nil {
		t.Fatalf("manager SUnsubscribe: %v", err)
	}
	n1b.expectCmd(t, "sunsubscribe", "a")
	n2.expectCmd(t, "sunsubscribe", "b")
	recvSubscription(t, events)
	recvSubscription(t, events)
	n1b.expectClosed(t)
	n2.expectClosed(t)
	waitNodeManagerGone(t, m, "n1:6379")
	waitNodeManagerGone(t, m, "n2:6379")
	_, _, schannels := h.Subscriptions()
	if len(schannels) != 0 {
		t.Fatalf("Subscriptions shard channels = %v, want none", schannels)
	}

	// The handle itself is still open and closes cleanly.
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// waitNodeManagerGone waits until the manager has no node manager for
// addr (pruning runs from the delivering goroutine).
func waitNodeManagerGone(t *testing.T, m *ClusterManager, addr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		m.mu.Lock()
		_, ok := m.nodeManagers[addr]
		m.mu.Unlock()
		if !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node manager for %s was not pruned", addr)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestClusterCloseEndsStreams pins the teardown contract: the manager's
// Close ends every handle's stream and every connection; a second Close
// reports ErrClosed; closing a handle of a closed manager is a nil
// no-op, while a handle closed twice on a live manager reports
// ErrClosed; and a handle born of a closed manager is born closed.
func TestClusterCloseEndsStreams(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	if _, err := h.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	bc := c.broadcast.waitDial(t)
	msgs := h.Channel()

	h2 := m.NewHandle()
	if err := h2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := h2.Close(); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("second Close = %v, want pool.ErrClosed", err)
	}
	if _, err := h2.SSubscribe(ctx, "a"); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("SSubscribe after Close = %v, want pool.ErrClosed", err)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("manager Close: %v", err)
	}
	expectChanClosed(t, msgs)
	n1.expectClosed(t)
	bc.expectClosed(t)
	if err := m.Close(); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("second manager Close = %v, want pool.ErrClosed", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("handle Close after manager Close = %v, want nil", err)
	}

	born := m.NewHandle()
	if _, ok := <-born.Events(); ok {
		t.Fatal("a handle of a closed manager has an open events stream")
	}
	if _, err := born.Subscribe(ctx, "x"); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("Subscribe on a born-closed handle = %v, want pool.ErrClosed", err)
	}
}

// TestClusterDialFailureKeepsIntent pins that a shard subscribe whose
// node cannot be dialed is reported but kept: the part is attached with
// its registration, and the engine's reconnect establishes it once the
// node is back — no sweep needed.
func TestClusterDialFailureKeepsIntent(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	dialErr := errors.New("node down")
	c.nodes["n1:6379"].setDialErr(dialErr)
	m := newTestClusterManager(t, c)

	h := m.NewHandle()
	events := h.ChannelWithSubscriptions()
	if _, err := h.SSubscribe(ctx, "a"); !errors.Is(err, dialErr) {
		t.Fatalf("SSubscribe with the node down = %v, want %v", err, dialErr)
	}
	c.waitReload(t)
	_, _, schannels := h.Subscriptions()
	if !slices.Equal(schannels, []string{"a"}) {
		t.Fatalf("Subscriptions shard channels = %v, want [a]", schannels)
	}

	c.nodes["n1:6379"].setDialErr(nil)
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	if sub := recvSubscription(t, events); sub.Kind != "ssubscribe" || sub.Channel != "a" {
		t.Fatalf("confirmation = %v", sub)
	}
}

// TestClusterPingOnePong pins that a Ping over several parts surfaces
// exactly one pong, and that DeliverError reaches the stream.
func TestClusterPingOnePong(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	for _, srv := range c.nodes {
		srv.autoPong = true
	}
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a", "b")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "b")
	// Drain the two confirmations.
	for range 2 {
		recvSubscription(t, h.Events())
	}

	if err := h.Ping(ctx, "hi"); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	n1.expectCmd(t, "ping", "hi")
	n2.expectCmd(t, "ping", "hi")
	if pong, ok := recvEvent(t, h.Events()).(*Pong); !ok || pong.Payload != "hi" {
		t.Fatalf("event after Ping = %v, want one pong", pong)
	}
	select {
	case ev := <-h.Events():
		t.Fatalf("second event after one Ping: %v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	wantErr := errors.New("initial")
	h.DeliverError(wantErr)
	if ev := recvEvent(t, h.Events()); ev != wantErr {
		t.Fatalf("event after DeliverError = %v, want %v", ev, wantErr)
	}
}

// TestClusterChannelOptionScope pins that on a composite handle the
// size option shapes its own channel only, while a connection option
// reaches the seed config and every owned node manager.
func TestClusterChannelOptionScope(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	c.nodes["n1:6379"].waitDial(t)
	seedSize, _ := m.consumerSettings()

	ch := h.Channel(func(cfg PubSubConfiger) {
		cfg.UpdateChannelSize(7)
		cfg.UpdatePingTimeout(3 * time.Second)
	})
	if cap(ch) != 7 {
		t.Fatalf("channel cap = %d, want 7", cap(ch))
	}
	if size, _ := m.consumerSettings(); size != seedSize {
		t.Fatalf("seed ChanSize = %d, want unchanged %d", size, seedSize)
	}
	if next := m.NewHandle().(*clusterShardHandle); cap(next.events) != seedSize {
		t.Fatalf("next handle's events cap = %d, want %d", cap(next.events), seedSize)
	}

	pingTimeout := func(nm *Manager) time.Duration {
		nm.mu.RLock()
		defer nm.mu.RUnlock()
		return nm.cfg.PingTimeout
	}
	if got := pingTimeout(m.nodeManager("n1:6379")); got != 3*time.Second {
		t.Fatalf("node manager PingTimeout = %s, want 3s", got)
	}
	if got := pingTimeout(m.broadcast); got != 3*time.Second {
		t.Fatalf("broadcast PingTimeout = %s, want 3s", got)
	}
}

// TestClusterMovedTriggersReroute pins the MOVED path: a node rejecting
// SSUBSCRIBE with MOVED surfaces the error on the composite stream and
// asks for a topology reload; the sweep that follows the reload moves
// the channel to its new owner and releases the old node.
func TestClusterMovedTriggersReroute(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379") // stale view: n1 no longer serves the slot
	c.nodes["n1:6379"].autoConfirm = false
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n1.sendError(t, "MOVED 15495 n2:6379")

	if ev, ok := recvEvent(t, h.Events()).(error); !ok || !isMovedError(ev) {
		t.Fatalf("event after MOVED = %v, want the MOVED error", ev)
	}
	c.waitReload(t)

	// The reload brings the fresh view; its sweep moves the channel.
	c.own("a", "n2:6379")
	m.ScheduleReroute()
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "a")
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.expectClosed(t)
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Kind != "ssubscribe" || sub.Count != 1 {
		t.Fatalf("event after the move = %v, want ssubscribe a (count 1)", sub)
	}
}

// TestClusterRerouteReleasesAfterConfirm pins that a moving channel is
// released on its old node only once the new node confirmed the
// subscription: the two nodes act on different connections, so an
// unsubscribe sent earlier could outrun the subscribe and open a
// delivery gap. The old node keeps delivering until then.
func TestClusterRerouteReleasesAfterConfirm(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.nodes["n2:6379"].autoConfirm = false
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, events)

	c.own("a", "n2:6379")
	m.rerouteShards(ctx)
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "a")

	// Unconfirmed on n2: n1 keeps the channel and keeps delivering.
	n1.expectNoCmd(t, 50*time.Millisecond)
	n1.sendMessage(t, "smessage", "a", "during-move")
	if msg, ok := recvEvent(t, events).(*Message); !ok || msg.Payload != "during-move" {
		t.Fatalf("event during the move = %v, want the message from n1", msg)
	}
	_, _, schannels := h.Subscriptions()
	if !slices.Equal(schannels, []string{"a"}) {
		t.Fatalf("Subscriptions shard channels = %v, want [a]", schannels)
	}

	// The confirmation lands the channel on n2 and releases n1.
	n2.sendConfirm(t, "ssubscribe", "a", 1)
	if sub := recvSubscription(t, events); sub.Channel != "a" || sub.Count != 1 {
		t.Fatalf("resubscription = %v (count %d), want ssubscribe a with count 1", sub, sub.Count)
	}
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.expectClosed(t)
	n2.sendMessage(t, "smessage", "a", "after-move")
	if msg, ok := recvEvent(t, events).(*Message); !ok || msg.Payload != "after-move" {
		t.Fatalf("event after the move = %v, want the message from n2 (no sunsubscribe)", msg)
	}
}

// TestClusterRerouteDialFailureKeepsOldNode pins that a move whose new
// node cannot be dialed leaves the channel on the old node — still
// delivering — and completes once the new node comes back and confirms.
func TestClusterRerouteDialFailureKeepsOldNode(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, events)

	dialErr := errors.New("node down")
	c.nodes["n2:6379"].setDialErr(dialErr)
	c.own("a", "n2:6379")
	m.rerouteShards(ctx)
	c.waitReload(t) // the failed move asks for a fresh view

	n1.expectNoCmd(t, 50*time.Millisecond)
	n1.sendMessage(t, "smessage", "a", "while-down")
	if msg, ok := recvEvent(t, events).(*Message); !ok || msg.Payload != "while-down" {
		t.Fatalf("event while n2 is down = %v, want the message from n1", msg)
	}

	// n2 is back: the engine's reconnect replays the subscribe, its
	// confirmation completes the move.
	c.nodes["n2:6379"].setDialErr(nil)
	n2 := c.nodes["n2:6379"].waitDial(t)
	n2.expectCmd(t, "ssubscribe", "a")
	if sub := recvSubscription(t, events); sub.Channel != "a" || sub.Count != 1 {
		t.Fatalf("resubscription = %v (count %d), want ssubscribe a with count 1", sub, sub.Count)
	}
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.expectClosed(t)
}

// TestClusterClientSetNamePong pins that a handle's ClientSetName names
// the broadcast connection and that the +OK reply reaches the handle's
// Events as a Pong — the documented way the reply is drained — rather
// than being consumed silently.
func TestClusterClientSetNamePong(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	m := newTestClusterManager(t, c)

	h := m.NewHandle()
	if err := h.ClientSetName(ctx, "worker"); err != nil {
		t.Fatalf("ClientSetName: %v", err)
	}
	bc := c.broadcast.waitDial(t)
	bc.expectCmd(t, "client", "setname", "worker")
	bc.write(t, "+OK\r\n")
	if _, ok := recvEvent(t, h.Events()).(*Pong); !ok {
		t.Fatal("the +OK reply of ClientSetName did not surface as a Pong on Events")
	}
}

// TestClusterEmptyHandlePing pins that a handle with no subscriptions
// pings through its own broadcast part: the pong reaches its Events (a
// manager-level ping would consume it silently and leave Receive
// waiting), and closing the handle releases the connection the ping
// dialed instead of leaving it to the cluster client's Close.
func TestClusterEmptyHandlePing(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.broadcast.autoPong = true
	m := newTestClusterManager(t, c)

	h := m.NewHandle()
	if err := h.Ping(ctx, "hi"); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	bc := c.broadcast.waitDial(t)
	bc.expectCmd(t, "ping", "hi")
	if pong, ok := recvEvent(t, h.Events()).(*Pong); !ok || pong.Payload != "hi" {
		t.Fatalf("event after Ping = %v, want the pong with payload hi", pong)
	}

	// A silent ping stays silent, and the second ping reuses the part.
	if err := h.PingSilent(ctx); err != nil {
		t.Fatalf("PingSilent: %v", err)
	}
	bc.expectCmd(t, "ping")
	select {
	case ev := <-h.Events():
		t.Fatalf("event after PingSilent = %v, want none", ev)
	case <-time.After(50 * time.Millisecond):
	}

	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	bc.expectClosed(t)
	select {
	case _, ok := <-h.Events():
		if ok {
			t.Fatal("Events delivered after Close, want it closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Events to close")
	}
}

// TestClusterRerouteKeepsSubscribeContextValues pins that the dials a
// re-route sweep makes — for a moved channel and for one that could not
// be placed when subscribed — carry the context values of the
// SSubscribe call, with its cancellation detached: credentials chosen
// per context (CredentialsProviderContext) must be the subscriber's on
// the new node too.
func TestClusterRerouteKeepsSubscribeContextValues(t *testing.T) {
	type tenantKey struct{}
	type seen struct {
		addr   string
		tenant any
		ctxErr error
	}
	c := newFakeCluster("n1:6379", "n2:6379", "n3:6379")
	dials := make(chan seen, 8)
	c.onDial = func(ctx context.Context, addr string) {
		dials <- seen{addr: addr, tenant: ctx.Value(tenantKey{}), ctxErr: ctx.Err()}
	}
	c.own("a", "n1:6379") // b has no owner yet: it stays unplaced
	m := newTestClusterManager(t, c)

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), tenantKey{}, "acme"))
	h := m.NewHandle()
	if _, err := h.SSubscribe(ctx, "a"); err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	if d := <-dials; d.addr != "n1:6379" || d.tenant != "acme" {
		t.Fatalf("subscribe dial = %+v, want n1 with tenant acme", d)
	}
	// b has no owner: it is recorded as intent for the sweep to place.
	if _, err := h.SSubscribe(ctx, "b"); err == nil {
		t.Fatal("SSubscribe of an ownerless channel succeeded")
	}
	c.waitReload(t)
	cancel() // the subscriber's context is long gone when the sweep runs

	// The sweep moves a to n2 and places b on n3: both dials carry the
	// subscriber's values on a live context.
	c.own("a", "n2:6379")
	c.own("b", "n3:6379")
	m.rerouteShards(context.Background())
	for range 2 {
		d := <-dials
		if d.tenant != "acme" || d.ctxErr != nil {
			t.Fatalf("re-route dial to %s saw tenant %v (ctx err %v), want acme and a live context", d.addr, d.tenant, d.ctxErr)
		}
	}
	c.nodes["n2:6379"].waitDial(t).expectCmd(t, "ssubscribe", "a")
	c.nodes["n3:6379"].waitDial(t).expectCmd(t, "ssubscribe", "b")
}

// TestClusterJoinSurvivesPartRelease pins that a channel joining a
// node's existing part while that part's last channel is being released
// is not torn down with it: the release confirmation finds the joining
// channel placed and keeps the part. The interleaving is forced: a
// second handle keeps the node's connection alive, the composite's
// events are left unread so the part's forwarder parks with the release
// confirmation queued behind them, the fake's read loop is paused so the
// join's SSUBSCRIBE write parks on the pipe, and draining events then
// delivers the confirmation mid-join.
func TestClusterJoinSurvivesPartRelease(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	c.own("b", "n1:6379")
	c.own("c", "n1:6379")
	srv := c.nodes["n1:6379"]
	srv.autoConfirm = false
	cfg := testConfig("")
	cfg.WriteTimeout = 5 * time.Second // the parked write must outlive the interleaving
	m := NewClusterManager(cfg, c)
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := srv.waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n1.sendConfirm(t, "ssubscribe", "a", 1)
	recvSubscription(t, events)
	// A second subscriber keeps the node's connection alive once a is
	// released.
	other, err := m.SSubscribe(ctx, "c")
	if err != nil {
		t.Fatalf("SSubscribe c: %v", err)
	}
	n1.expectCmd(t, "ssubscribe", "c")
	n1.sendConfirm(t, "ssubscribe", "c", 2)
	recvSubscription(t, other.Events())

	// Park the forwarder on the unread events, then release a: the read
	// loop pauses after the SUNSUBSCRIBE, and the release confirmation
	// queues up behind the messages.
	for i := range 3 * cfg.ChanSize {
		n1.sendMessage(t, "smessage", "a", "fill-"+string(rune('a'+i%26)))
	}
	n1.pauseAfterNext()
	if err := h.SUnsubscribe(ctx, "a"); err != nil {
		t.Fatalf("SUnsubscribe a: %v", err)
	}
	n1.expectCmd(t, "sunsubscribe", "a")
	n1.sendConfirm(t, "sunsubscribe", "a", 1)
	time.Sleep(20 * time.Millisecond)

	// The join picks the same part; its write parks on the pipe.
	joined := make(chan error, 1)
	go func() {
		_, err := h.SSubscribe(ctx, "b")
		joined <- err
	}()
	time.Sleep(20 * time.Millisecond)

	// Draining delivers the release confirmation while the join is in
	// flight.
	if sub := recvSubscription(t, events); sub.Kind != "sunsubscribe" || sub.Channel != "a" {
		t.Fatalf("confirmation = %v, want sunsubscribe a", sub)
	}
	time.Sleep(20 * time.Millisecond)

	n1.paused.Store(false)
	n1.expectCmd(t, "ssubscribe", "b")
	n1.sendConfirm(t, "ssubscribe", "b", 2)
	if err := <-joined; err != nil {
		t.Fatalf("SSubscribe b: %v", err)
	}
	if sub := recvSubscription(t, events); sub.Kind != "ssubscribe" || sub.Channel != "b" {
		t.Fatalf("confirmation = %v, want ssubscribe b", sub)
	}
	// The joined part lives on: b is not unsubscribed, and it delivers.
	n1.expectNoCmd(t, 50*time.Millisecond)
	n1.sendMessage(t, "smessage", "b", "hello")
	if msg, ok := recvEvent(t, events).(*Message); !ok || msg.Payload != "hello" {
		t.Fatalf("event = %v, want the message on b", msg)
	}
	if parts, _ := h.(*clusterShardHandle).openParts(); len(parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(parts))
	}
}

// awaitErr receives a call's result, failing the test if it takes
// longer than d: how a test pins that one operation does not wait on
// another's dial.
func awaitErr(t *testing.T, done <-chan error, d time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("call did not return within %v", d)
		return nil
	}
}

// TestClusterSSubscribeIndependentOfOtherHandleDial pins that one
// handle's subscribe, parked in the dial of a node that stopped
// answering, does not stall another handle's subscribe to a healthy
// node: the handles share no lock across a dial.
func TestClusterSSubscribeIndependentOfOtherHandleDial(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	m := newTestClusterManager(t, c)
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	c.nodes["n1:6379"].setDialGate(gate)

	// The first handle parks in n1's dial.
	parked := make(chan error, 1)
	go func() {
		_, err := m.SSubscribe(ctx, "a")
		parked <- err
	}()
	c.nodes["n1:6379"].waitGateHit(t)

	// The second handle's subscribe to n2 completes within its deadline.
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := m.SSubscribe(short, "b")
		done <- err
	}()
	if err := awaitErr(t, done, 2*time.Second); err != nil {
		t.Fatalf("SSubscribe b: %v", err)
	}
	c.nodes["n2:6379"].waitDial(t).expectCmd(t, "ssubscribe", "b")

	// Releasing the gate lets the first one land.
	close(gate)
	t.Cleanup(func() { gate = make(chan struct{}) }) // the deferred close must not close it twice
	if err := awaitErr(t, parked, 5*time.Second); err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	c.nodes["n1:6379"].waitDial(t).expectCmd(t, "ssubscribe", "a")
}

// TestClusterSSubscribeIndependentOfSweepDial pins that a re-route
// sweep parked in a dial — moving one of the handle's channels to a
// node that stopped answering — does not stall the same handle's
// subscribe to a healthy node: the handle's operation lock is released
// for the writes.
func TestClusterSSubscribeIndependentOfSweepDial(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379", "n3:6379")
	c.own("a", "n1:6379")
	c.own("b", "n2:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, events)

	// a moves to n3, which does not answer its dial: the sweep parks.
	gate := make(chan struct{})
	c.nodes["n3:6379"].setDialGate(gate)
	c.own("a", "n3:6379")
	swept := make(chan struct{})
	go func() {
		m.rerouteShards(ctx)
		close(swept)
	}()
	c.nodes["n3:6379"].waitGateHit(t)

	// The handle's subscribe to n2 completes within its deadline.
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := h.SSubscribe(short, "b")
		done <- err
	}()
	if err := awaitErr(t, done, 2*time.Second); err != nil {
		t.Fatalf("SSubscribe b: %v", err)
	}
	c.nodes["n2:6379"].waitDial(t).expectCmd(t, "ssubscribe", "b")
	if sub := recvSubscription(t, events); sub.Kind != "ssubscribe" || sub.Channel != "b" {
		t.Fatalf("confirmation = %v, want ssubscribe b", sub)
	}

	// The sweep lands once n3 answers, and releases a on n1.
	close(gate)
	c.nodes["n3:6379"].waitDial(t).expectCmd(t, "ssubscribe", "a")
	n1.expectCmd(t, "sunsubscribe", "a")
	select {
	case <-swept:
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep did not finish")
	}
	_, _, schannels := h.Subscriptions()
	slices.Sort(schannels)
	if !slices.Equal(schannels, []string{"a", "b"}) {
		t.Fatalf("Subscriptions = %v, want [a b]", schannels)
	}
}

// TestClusterSUnsubscribeDuringSubscribeDial pins the write protocol
// behind the released lock: a channel released while its subscribe
// write is parked in the node's dial is not unsubscribed by the
// releaser — that could reach the node before the subscribe — but by
// the writer once the write returned, so the node ends up unsubscribed
// and the emptied part is pruned. The release itself does not wait on
// the dial.
func TestClusterSUnsubscribeDuringSubscribeDial(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)
	gate := make(chan struct{})
	c.nodes["n1:6379"].setDialGate(gate)

	h := m.NewHandle()
	events := h.ChannelWithSubscriptions()
	subscribed := make(chan error, 1)
	go func() {
		_, err := h.SSubscribe(ctx, "a")
		subscribed <- err
	}()
	c.nodes["n1:6379"].waitGateHit(t)

	done := make(chan error, 1)
	go func() { done <- h.SUnsubscribe(ctx, "a") }()
	if err := awaitErr(t, done, 2*time.Second); err != nil {
		t.Fatalf("SUnsubscribe a: %v", err)
	}
	// Nothing reached the node yet: the dial is still parked.
	select {
	case <-c.nodes["n1:6379"].dialCh:
		t.Fatal("the node was dialed while the gate was closed")
	default:
	}

	// The dial lands: the subscribe is written first, the release after.
	close(gate)
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	n1.expectCmd(t, "sunsubscribe", "a")
	if err := awaitErr(t, subscribed, 5*time.Second); err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	// The stream ends on the release, with the composite unsubscribed.
	// The subscribe confirmation shows only when it is read before the
	// release reaches the node's manager (as for a standalone handle
	// that subscribes and unsubscribes back to back).
	sub := recvSubscription(t, events)
	if sub.Kind == "ssubscribe" && sub.Channel == "a" && sub.Count == 1 {
		sub = recvSubscription(t, events)
	}
	if sub.Kind != "sunsubscribe" || sub.Channel != "a" || sub.Count != 0 {
		t.Fatalf("confirmation = %v (count %d), want sunsubscribe a with count 0", sub, sub.Count)
	}
	n1.expectClosed(t)
	waitNodeManagerGone(t, m, "n1:6379")
	if _, _, schannels := h.Subscriptions(); len(schannels) != 0 {
		t.Fatalf("Subscriptions = %v, want none", schannels)
	}
	if parts, _ := h.(*clusterShardHandle).openParts(); len(parts) != 0 {
		t.Fatalf("parts = %d, want none", len(parts))
	}
}

// TestClusterOperationLockWaitHonorsContext pins that waiting for the
// handle's operation lock gives up when the caller's context ends: a
// subscribe held up by another operation of the same handle returns
// that context's error within its deadline, instead of waiting it out.
func TestClusterOperationLockWaitHonorsContext(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	c.own("b", "n1:6379")
	m := newTestClusterManager(t, c)
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	c.setResolveGate(gate)

	// One operation holds the lock, parked in its resolve.
	h := m.NewHandle()
	parked := make(chan error, 1)
	go func() {
		_, err := h.SSubscribe(ctx, "a")
		parked <- err
	}()
	c.waitResolveHit(t)

	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := h.SSubscribe(short, "b")
		done <- err
	}()
	if err := awaitErr(t, done, 2*time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SSubscribe b = %v, want context.DeadlineExceeded", err)
	}
	// b was never recorded: the call did nothing (a is the parked call's
	// intent).
	if _, _, schannels := h.Subscriptions(); slices.Contains(schannels, "b") {
		t.Fatalf("Subscriptions = %v, want b absent", schannels)
	}
}

// TestClusterSUnsubscribeCanceledContextLeavesState pins that an
// SUnsubscribe with a cancelled context changes nothing: the channels
// stay subscribed on their node and in the composite's view, and a
// retry with a live context releases them. (A release recorded but not
// written would leave the node subscribed with nothing to retry.)
func TestClusterSUnsubscribeCanceledContextLeavesState(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	events := h.ChannelWithSubscriptions()
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, events)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := h.SUnsubscribe(cancelled, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SUnsubscribe with a cancelled context = %v, want context.Canceled", err)
	}
	n1.expectNoCmd(t, 50*time.Millisecond)
	if _, _, schannels := h.Subscriptions(); !slices.Equal(schannels, []string{"a"}) {
		t.Fatalf("Subscriptions = %v, want [a]", schannels)
	}
	// The node still delivers.
	n1.sendMessage(t, "smessage", "a", "hello")
	if msg, ok := recvEvent(t, events).(*Message); !ok || msg.Payload != "hello" {
		t.Fatalf("event = %v, want the message on a", msg)
	}

	// The retry releases it.
	if err := h.SUnsubscribe(ctx, "a"); err != nil {
		t.Fatalf("SUnsubscribe a: %v", err)
	}
	n1.expectCmd(t, "sunsubscribe", "a")
	if sub := recvSubscription(t, events); sub.Kind != "sunsubscribe" || sub.Channel != "a" || sub.Count != 0 {
		t.Fatalf("confirmation = %v (count %d), want sunsubscribe a with count 0", sub, sub.Count)
	}
	n1.expectClosed(t)
	waitNodeManagerGone(t, m, "n1:6379")
}

// TestClusterUnsubscribeWithoutSubscriptionConfirms pins that releasing
// what the handle does not hold still answers, as the server and a
// standalone handle do: a confirmation per named channel or pattern, a
// bare one for a release of everything, each with the composite's
// Count — so a Receive awaiting the reply returns. Nothing is dialed.
func TestClusterUnsubscribeWithoutSubscriptionConfirms(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("s", "n1:6379")
	m := newTestClusterManager(t, c)

	h := m.NewHandle()
	events := h.ChannelWithSubscriptions()
	expect := func(call string, err error, kind, channel string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", call, err)
		}
		if sub := recvSubscription(t, events); sub.Kind != kind || sub.Channel != channel || sub.Count != 0 {
			t.Fatalf("%s: confirmation = %v (count %d), want %s %q with count 0", call, sub, sub.Count, kind, channel)
		}
	}
	expect("Unsubscribe x", h.Unsubscribe(ctx, "x"), "unsubscribe", "x")
	expect("Unsubscribe", h.Unsubscribe(ctx), "unsubscribe", "")
	expect("PUnsubscribe p*", h.PUnsubscribe(ctx, "p*"), "punsubscribe", "p*")
	expect("PUnsubscribe", h.PUnsubscribe(ctx), "punsubscribe", "")
	expect("SUnsubscribe s", h.SUnsubscribe(ctx, "s"), "sunsubscribe", "s")
	expect("SUnsubscribe", h.SUnsubscribe(ctx), "sunsubscribe", "")

	select {
	case <-c.broadcast.dialCh:
		t.Fatal("the broadcast connection was dialed")
	case <-c.nodes["n1:6379"].dialCh:
		t.Fatal("a node was dialed")
	default:
	}

	// A release naming a placed channel and one no part carries answers
	// both: the node's confirmation for the first, a synthesized one for
	// the second.
	if _, err := h.SSubscribe(ctx, "s"); err != nil {
		t.Fatalf("SSubscribe s: %v", err)
	}
	n1 := c.nodes["n1:6379"].waitDial(t)
	n1.expectCmd(t, "ssubscribe", "s")
	recvSubscription(t, events)
	if err := h.SUnsubscribe(ctx, "s", "zz"); err != nil {
		t.Fatalf("SUnsubscribe s zz: %v", err)
	}
	n1.expectCmd(t, "sunsubscribe", "s")
	got := []string{recvSubscription(t, events).Channel, recvSubscription(t, events).Channel}
	slices.Sort(got)
	if !slices.Equal(got, []string{"s", "zz"}) {
		t.Fatalf("confirmations for = %v, want [s zz]", got)
	}
	n1.expectClosed(t)
	waitNodeManagerGone(t, m, "n1:6379")
}

// countResolveHits counts the resolves that reach the gate within d.
func (c *fakeCluster) countResolveHits(d time.Duration) int {
	deadline := time.After(d)
	n := 0
	for {
		select {
		case <-c.resolveHit:
			n++
		case <-deadline:
			return n
		}
	}
}

// waitSweepIdle waits until no sweeper goroutine runs.
func waitSweepIdle(t *testing.T, m *ClusterManager) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for m.sweeping.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the sweeper did not exit")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestClusterScheduleRerouteCoalesces pins that re-route requests made
// while a sweep runs do not each start a sweep of their own: one
// sweeper serves them all with a single follow-up sweep after the
// cooldown, then exits.
func TestClusterScheduleRerouteCoalesces(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	c.nodes["n1:6379"].waitDial(t).expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, h.ChannelWithSubscriptions())

	// The first request's sweep parks in its resolve; ten more arrive.
	gate := make(chan struct{})
	c.setResolveGate(gate)
	m.ScheduleReroute()
	c.waitResolveHit(t)
	for range 10 {
		m.ScheduleReroute()
	}
	if got := c.countResolveHits(50 * time.Millisecond); got != 0 {
		t.Fatalf("resolves while the sweep was parked = %d, want 0", got)
	}

	// Released, the sweeper serves them with exactly one more sweep.
	close(gate)
	if got := c.countResolveHits(sweepCooldown + 300*time.Millisecond); got != 1 {
		t.Fatalf("follow-up sweeps = %d, want 1", got)
	}
	waitSweepIdle(t, m)

	// A request once it is idle starts a sweeper again.
	m.ScheduleReroute()
	c.waitResolveHit(t)
	waitSweepIdle(t, m)
}

// TestClusterCloseEndsSweep pins that closing the manager ends a sweep
// parked in a dial, without it requesting a reload on the way out.
func TestClusterCloseEndsSweep(t *testing.T) {
	ctx := context.Background()
	c := newFakeCluster("n1:6379", "n2:6379")
	c.own("a", "n1:6379")
	m := newTestClusterManager(t, c)

	h, err := m.SSubscribe(ctx, "a")
	if err != nil {
		t.Fatalf("SSubscribe a: %v", err)
	}
	c.nodes["n1:6379"].waitDial(t).expectCmd(t, "ssubscribe", "a")
	recvSubscription(t, h.ChannelWithSubscriptions())

	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	c.nodes["n2:6379"].setDialGate(gate)
	c.own("a", "n2:6379")
	m.ScheduleReroute()
	c.nodes["n2:6379"].waitGateHit(t)

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitSweepIdle(t, m)
	select {
	case <-c.reloads:
		t.Fatal("the ending sweep requested a reload")
	case <-time.After(50 * time.Millisecond):
	}
}

// Two confirmations and a message reach the same one-slot channel. Only
// the timed-out message counts as a lost delivery.
func TestClusterChannelDropMetric(t *testing.T) {
	const addr = "n1:6379"
	c := newFakeCluster(addr)
	c.own("a", addr)
	c.own("b", addr)
	rec := &dropRecorder{Recorder: otel.NoopRecorder()}
	cfg := testConfig("")
	cfg.Recorder = rec
	m := NewClusterManager(cfg, c)
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.SSubscribe(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	node := c.nodes[addr].waitDial(t)
	node.expectCmd(t, "ssubscribe", "a")
	ch := h.ChannelWithSubscriptions(func(opt PubSubConfiger) {
		opt.UpdateChannelSize(1)
		opt.UpdateSendTimeout(10 * time.Millisecond)
	})
	if _, err := h.SSubscribe(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	node.expectCmd(t, "ssubscribe", "b")
	node.sendMessage(t, "smessage", "b", "late")
	waitUntil(t, "message send timeout", func() bool { return rec.timeout.Load() > 0 })
	if got := h.Dropped(); got != 1 {
		t.Fatalf("message drops = %d, want 1", got)
	}
	if got := rec.timeout.Load(); got != 1 || rec.overflow.Load() != 0 {
		t.Fatalf("drop metrics: timeout=%d overflow=%d, want 1 and 0", got, rec.overflow.Load())
	}
	if got := recvSubscription(t, ch).Channel; got != "a" {
		t.Fatalf("first confirmation = %q, want a", got)
	}
}

// TestClusterDroppedSurvivesPartRemoval checks that a shard's backlog drops
// belong to the subscriber, not to the lifetime of a node subscription.
func TestClusterDroppedSurvivesPartRemoval(t *testing.T) {
	ctx := context.Background()
	const addr = "n1:6379"
	c := newFakeCluster(addr)
	c.own("slow", addr)
	c.own("fence", addr)
	cfg := testConfig("")
	cfg.ChanSize = 1
	cfg.BacklogLimit = 1 // A message cannot fit in the backlog.
	rec := &dropRecorder{Recorder: otel.NoopRecorder()}
	cfg.Recorder = rec
	m := NewClusterManager(cfg, c)
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.SSubscribe(ctx, "slow")
	if err != nil {
		t.Fatal(err)
	}
	node := c.nodes[addr].waitDial(t)
	node.expectCmd(t, "ssubscribe", "slow")
	recvSubscription(t, h.Events())

	fence, err := m.SSubscribe(ctx, "fence")
	if err != nil {
		t.Fatal(err)
	}
	node.expectCmd(t, "ssubscribe", "fence")
	recvSubscription(t, fence.Events())

	for range 16 {
		node.sendMessage(t, "smessage", "slow", "queued")
	}
	node.sendMessage(t, "smessage", "fence", "done")
	if msg, ok := recvEvent(t, fence.Events()).(*Message); !ok || msg.Payload != "done" {
		t.Fatalf("did not receive the fence message: %v", msg)
	}
	dropped := h.Dropped()
	if dropped == 0 || fence.Dropped() != 0 {
		t.Fatalf("drops: slow=%d, fence=%d; want drops only on slow", dropped, fence.Dropped())
	}

	if err := h.SUnsubscribe(ctx, "slow"); err != nil {
		t.Fatal(err)
	}
	node.expectCmd(t, "sunsubscribe", "slow")
	recvSubscription(t, h.Events())
	composite := h.(*clusterShardHandle)
	deadline := time.Now().Add(5 * time.Second)
	for {
		parts, _ := composite.openParts()
		if len(parts) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("shard part was not removed")
		}
		time.Sleep(time.Millisecond)
	}
	if got := h.Dropped(); got != dropped {
		t.Fatalf("drops after part removal = %d, want %d", got, dropped)
	}
	if got := rec.overflow.Load(); got != int64(dropped) {
		t.Fatalf("overflow metric after part removal = %d, want %d", got, dropped)
	}
}
