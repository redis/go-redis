package pubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

func subscribeAck(t *testing.T, h PubSuber, channels ...string) *PubSubAck {
	t.Helper()
	ack, err := h.SubscribeWithAck(t.Context(), channels...)
	if err != nil {
		t.Fatal(err)
	}
	return ack
}

func waitAck(t *testing.T, ack *PubSubAck) error {
	t.Helper()
	select {
	case <-ack.Done():
		return ack.Wait(t.Context())
	case <-time.After(5 * time.Second):
		t.Fatal("receipt did not settle")
		return nil
	}
}

func assertPending(t *testing.T, ack *PubSubAck) {
	t.Helper()
	select {
	case <-ack.Done():
		t.Fatalf("premature completion with %v", ack.Wait(t.Context()))
	default:
	}
}

func TestSubscribeWithAckReplacement(t *testing.T) {
	srv := newFakeServer()
	h := newTestManager(t, srv, testConfig("node:6379")).NewHandle()
	first := subscribeAck(t, h, "news")
	conn := srv.waitDial(t)
	conn.expectCmd(t, "subscribe", "news")
	if err := h.Unsubscribe(t.Context(), "news"); err != nil {
		t.Fatal(err)
	}
	conn.expectCmd(t, "unsubscribe", "news")
	second := subscribeAck(t, h, "news")
	conn.expectCmd(t, "subscribe", "news")

	// All three commands have been written before we release the first reply.
	conn.sendConfirm(t, "subscribe", "news", 1)
	if sub := recvSubscription(t, h.Events()); sub.Ack != first {
		t.Fatal("late reply lost its original identity")
	}
	if err := waitAck(t, first); err != nil {
		t.Fatal(err)
	}
	assertPending(t, second)
	conn.sendConfirm(t, "unsubscribe", "news", 0)
	if sub := recvSubscription(t, h.Events()); sub.Ack != nil {
		t.Fatal("unsubscribe carried a receipt")
	}
	assertPending(t, second)
	conn.sendConfirm(t, "subscribe", "news", 1)
	if err := waitAck(t, second); err != nil {
		t.Fatal(err)
	}
	if sub := recvSubscription(t, h.Events()); sub.Ack != second {
		t.Fatal("replacement reply lost its identity")
	}
}

func TestSubscribeWithAckReplay(t *testing.T) {
	srv := newFakeServer()
	h := newTestManager(t, srv, testConfig("node:6379")).NewHandle()
	first := subscribeAck(t, h, "news")
	old := srv.waitDial(t)
	old.expectCmd(t, "subscribe", "news")
	_ = old.conn.Close()
	conn := srv.waitDial(t)
	conn.expectCmd(t, "subscribe", "news")
	if err := waitAck(t, first); err == nil || errors.Is(err, pool.ErrClosed) {
		t.Fatalf("lost connection should report its network error, got %v", err)
	}
	second := subscribeAck(t, h, "news")
	conn.expectCmd(t, "subscribe", "news")
	conn.sendConfirm(t, "subscribe", "news", 1)
	if sub := recvSubscription(t, h.Events()); sub.Ack != nil {
		t.Fatal("automatic replay carried a receipt")
	}
	assertPending(t, second)
	conn.sendConfirm(t, "subscribe", "news", 1)
	if err := waitAck(t, second); err != nil {
		t.Fatal(err)
	}
}

func TestSubscribeWithAckBatch(t *testing.T) {
	srv := newFakeServer()
	h := newTestManager(t, srv, testConfig("node:6379")).NewHandle()
	ack := subscribeAck(t, h, "a", "b", "a")
	conn := srv.waitDial(t)
	conn.expectCmd(t, "subscribe", "a", "b", "a")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ack.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait returned %v", err)
	}
	for i, name := range []string{"a", "b", "a"} {
		assertPending(t, ack)
		conn.sendConfirm(t, "subscribe", name, min(i+1, 2))
		if sub := recvSubscription(t, h.Events()); sub.Ack != ack {
			t.Fatal("batch confirmation lost its receipt")
		}
	}
	if err := waitAck(t, ack); err != nil {
		t.Fatal(err)
	}
	if err := ack.Wait(ctx); err != nil {
		t.Fatalf("settled result lost to cancellation: %v", err)
	}
}

func TestSubscribeWithAckCloseAndRejection(t *testing.T) {
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))
	a, b := m.NewHandle(), m.NewHandle()
	first := subscribeAck(t, a, "news")
	conn := srv.waitDial(t)
	conn.expectCmd(t, "subscribe", "news")
	second := subscribeAck(t, b, "news")
	conn.expectCmd(t, "subscribe", "news")
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := waitAck(t, first); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("closed handle returned %v", err)
	}
	// Closing a must leave its place in the ledger intact.
	conn.sendConfirm(t, "subscribe", "news", 1)
	conn.sendError(t, "NOPERM rejected")
	err := waitAck(t, second)
	if err == nil || err.Error() != "NOPERM rejected" {
		t.Fatalf("rejected command returned %v", err)
	}
	if ev := recvEvent(t, b.Events()); ev != err {
		t.Fatalf("unexpected error event %v", ev)
	}
	pending := subscribeAck(t, b, "new")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := waitAck(t, pending); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("closing the last handle returned %v", err)
	}
}

func TestSubscribeWithAckManagerClose(t *testing.T) {
	srv := newFakeServer()
	hooks := testHooks(srv)
	var pending *PubSubAck
	hooks.closeConn = func(cn *pool.Conn) error {
		err := cn.Close()
		// Make the reader observe the socket error before Close takes
		// the manager lock to finish tearing down the handles.
		if pending != nil {
			select {
			case <-pending.Done():
			case <-time.After(5 * time.Second):
				t.Error("reader did not settle the receipt during close")
			}
		}
		return err
	}
	m := NewManager(testConfig("node:6379"), hooks)
	t.Cleanup(func() { _ = m.Close() })
	pending = subscribeAck(t, m.NewHandle(), "news")
	srv.waitDial(t).expectCmd(t, "subscribe", "news")
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := waitAck(t, pending); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("closed manager returned %v", err)
	}
}

func TestSubscribeWithAckSplitCommands(t *testing.T) {
	srv := newFakeServer()
	h := newTestManager(t, srv, testConfig("node:6379")).NewHandle()
	if _, err := h.Subscribe(t.Context(), "denied"); err != nil {
		t.Fatal(err)
	}
	conn := srv.waitDial(t)
	conn.expectCmd(t, "subscribe", "denied")
	conn.sendError(t, "NOPERM denied")
	if ev := recvEvent(t, h.Events()); ev == nil {
		t.Fatal("missing initial rejection")
	}
	// The manager isolates previously rejected names in their own commands.
	ack := subscribeAck(t, h, "denied", "news")
	conn.expectCmd(t, "subscribe", "news")
	conn.expectCmd(t, "subscribe", "denied")
	conn.sendError(t, "NOPERM news")
	if err := waitAck(t, ack); err == nil || err.Error() != "NOPERM news" {
		t.Fatalf("first error = %v", err)
	}
	conn.sendConfirm(t, "subscribe", "denied", 1)
	if sub := recvSubscription(t, h.Events()); sub.Ack != ack {
		t.Fatal("second command lost its receipt")
	}
	if err := waitAck(t, ack); err == nil || err.Error() != "NOPERM news" {
		t.Fatalf("late confirmation changed the result: %v", err)
	}
}

func TestSubscribeWithAckClusterBroadcast(t *testing.T) {
	cluster := newFakeCluster("n1:6379")
	h := newTestClusterManager(t, cluster).NewHandle()
	ack := subscribeAck(t, h, "news")
	cluster.broadcast.waitDial(t).expectCmd(t, "subscribe", "news")
	if err := waitAck(t, ack); err != nil {
		t.Fatal(err)
	}
	if sub := recvSubscription(t, h.ChannelWithSubscriptions()); sub.Ack != ack {
		t.Fatal("cluster broadcast lost its receipt")
	}
}
