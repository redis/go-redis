package pubsub

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/hashtag"
	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
)

type dropRecorder struct {
	otel.Recorder
	overflow atomic.Int64
	timeout  atomic.Int64
}

func (r *dropRecorder) RecordPubSubDrop(_ context.Context, reason string, count int64) {
	switch reason {
	case "backlog_overflow":
		r.overflow.Add(count)
	case "send_timeout":
		r.timeout.Add(count)
	}
}

func TestManagerFanout(t *testing.T) {
	ctx := context.Background()

	t.Run("MessageToSubscribedHandle", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "ch1")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		ch := h.Channel()

		fsc := srv.waitDial(t)
		if fsc.addr != "node:6379" {
			t.Fatalf("dialed %q, want %q", fsc.addr, "node:6379")
		}
		fsc.expectCmd(t, "subscribe", "ch1")
		fsc.sendConfirm(t, "subscribe", "ch1", 1)

		fsc.sendMessage(t, "message", "ch1", "hello")
		msg := recvMsg(t, ch)
		if msg.Channel != "ch1" || msg.Payload != "hello" {
			t.Fatalf("got %q on %q, want \"hello\" on \"ch1\"", msg.Payload, msg.Channel)
		}
	})

	t.Run("MessageToEveryHandleOnTheChannel", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h1, err := m.Subscribe(ctx, "shared")
		if err != nil {
			t.Fatalf("Subscribe h1: %v", err)
		}
		h2, err := m.Subscribe(ctx, "shared")
		if err != nil {
			t.Fatalf("Subscribe h2: %v", err)
		}
		ch1, ch2 := h1.Channel(), h2.Channel()

		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "shared")
		fsc.expectCmd(t, "subscribe", "shared") // re-sent, harmless
		fsc.sendConfirm(t, "subscribe", "shared", 1)
		fsc.sendConfirm(t, "subscribe", "shared", 1)

		fsc.sendMessage(t, "message", "shared", "both")
		if msg := recvMsg(t, ch1); msg.Payload != "both" {
			t.Fatalf("h1 got %q, want \"both\"", msg.Payload)
		}
		if msg := recvMsg(t, ch2); msg.Payload != "both" {
			t.Fatalf("h2 got %q, want \"both\"", msg.Payload)
		}
	})

	t.Run("PatternAndShardNamespacesAreSeparate", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		hp, err := m.PSubscribe(ctx, "news.*")
		if err != nil {
			t.Fatalf("PSubscribe: %v", err)
		}
		hs, err := m.SSubscribe(ctx, "news.tech")
		if err != nil {
			t.Fatalf("SSubscribe: %v", err)
		}
		chp, chs := hp.Channel(), hs.Channel()

		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "psubscribe", "news.*")
		fsc.expectCmd(t, "ssubscribe", "news.tech")
		fsc.sendConfirm(t, "psubscribe", "news.*", 1)
		fsc.sendConfirm(t, "ssubscribe", "news.tech", 1)

		fsc.sendMessage(t, "pmessage", "news.*", "news.tech", "p-payload")
		if msg := recvMsg(t, chp); msg.Pattern != "news.*" || msg.Payload != "p-payload" {
			t.Fatalf("pattern handle got %+v, want pattern=news.* payload=p-payload", msg)
		}

		fsc.sendMessage(t, "smessage", "news.tech", "s-payload")
		if msg := recvMsg(t, chs); msg.Payload != "s-payload" {
			t.Fatalf("shard handle got %q, want \"s-payload\"", msg.Payload)
		}

		// The smessage must not reach the pattern handle and vice versa.
		select {
		case msg := <-chp:
			t.Fatalf("pattern handle received cross-namespace message %+v", msg)
		case <-time.After(50 * time.Millisecond):
		}
	})

	t.Run("JoiningHandleGetsNoMessagesBeforeItsConfirmation", func(t *testing.T) {
		// A handle joining a name another handle already holds must not
		// receive messages read ahead of its own confirmation: they were
		// published before the server processed its SUBSCRIBE, and a
		// dedicated connection would have delivered the confirmation first.
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		owner, err := m.Subscribe(ctx, "live")
		if err != nil {
			t.Fatalf("Subscribe owner: %v", err)
		}
		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "live")
		fsc.sendConfirm(t, "subscribe", "live", 1)
		if sub, ok := recvEvent(t, owner.Events()).(*Subscription); !ok || sub.Channel != "live" {
			t.Fatalf("owner event = %#v, want the live confirmation", sub)
		}

		joiner, err := m.Subscribe(ctx, "live")
		if err != nil {
			t.Fatalf("Subscribe joiner: %v", err)
		}
		fsc.expectCmd(t, "subscribe", "live")

		// Published before the server processed the joiner's SUBSCRIBE.
		fsc.sendMessage(t, "message", "live", "early")
		if msg, ok := recvEvent(t, owner.Events()).(*Message); !ok || msg.Payload != "early" {
			t.Fatalf("owner event = %#v, want the early message", msg)
		}

		fsc.sendConfirm(t, "subscribe", "live", 1)
		fsc.sendMessage(t, "message", "live", "late")
		if sub, ok := recvEvent(t, joiner.Events()).(*Subscription); !ok || sub.Channel != "live" || sub.Count != 1 {
			t.Fatalf("joiner's first event = %#v, want its live confirmation (count 1)", sub)
		}
		if msg, ok := recvEvent(t, joiner.Events()).(*Message); !ok || msg.Payload != "late" {
			t.Fatalf("joiner's second event = %#v, want the late message", msg)
		}
		if msg, ok := recvEvent(t, owner.Events()).(*Message); !ok || msg.Payload != "late" {
			t.Fatalf("owner event = %#v, want the late message", msg)
		}
	})

	t.Run("ConfirmationsOnChannelWithSubscriptions", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "conf")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		events := h.ChannelWithSubscriptions()

		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "conf")

		fsc.sendConfirm(t, "subscribe", "conf", 1)
		select {
		case ev := <-events:
			sub, ok := ev.(*Subscription)
			if !ok || sub.Kind != "subscribe" || sub.Channel != "conf" || sub.Count != 1 {
				t.Fatalf("event = %#v, want subscribe confirmation for conf", ev)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the confirmation")
		}
	})

	t.Run("ChannelModesAreMutuallyExclusive", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "modes")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		srv.waitDial(t)
		h.Channel()

		// The conflicting call returns an already-closed channel.
		if _, ok := <-h.ChannelWithSubscriptions(); ok {
			t.Fatal("ChannelWithSubscriptions after Channel returned an open channel")
		}
	})
}

func TestManagerUnsubscribe(t *testing.T) {
	ctx := context.Background()

	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	h1, err := m.Subscribe(ctx, "shared")
	if err != nil {
		t.Fatalf("Subscribe h1: %v", err)
	}
	h2, err := m.Subscribe(ctx, "shared")
	if err != nil {
		t.Fatalf("Subscribe h2: %v", err)
	}
	if _, err := h2.Subscribe(ctx, "keep"); err != nil {
		t.Fatalf("Subscribe keep: %v", err)
	}
	ch2 := h2.Channel()

	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "shared")
	fsc.expectCmd(t, "subscribe", "shared")
	fsc.expectCmd(t, "subscribe", "keep")

	// h1 leaving "shared" must not unsubscribe it server-side: h2 still
	// listens — only the barrier PING whose pong confirms h1's release.
	// And a handle owning nothing stays usable and can subscribe again.
	if err := h1.Unsubscribe(ctx, "shared"); err != nil {
		t.Fatalf("h1 Unsubscribe: %v", err)
	}
	fsc.expectCmd(t, "ping")
	fsc.pong([]string{"ping"})
	fsc.expectNoCmd(t, 100*time.Millisecond)
	if _, err := h1.Subscribe(ctx, "revived"); err != nil {
		t.Fatalf("Subscribe after drain: %v", err)
	}
	fsc.expectCmd(t, "subscribe", "revived")

	// The last owner leaving sends the server-side unsubscribe, and keeps
	// the name's messages until its confirmation, as on a dedicated
	// connection: the server delivers every message published before the
	// UNSUBSCRIBE ahead of the confirmation. Nothing after it arrives.
	if err := h2.Unsubscribe(ctx, "shared"); err != nil {
		t.Fatalf("h2 Unsubscribe shared: %v", err)
	}
	fsc.expectCmd(t, "unsubscribe", "shared")
	fsc.sendMessage(t, "message", "shared", "in-flight")
	fsc.sendConfirm(t, "unsubscribe", "shared", 1)
	fsc.sendMessage(t, "message", "shared", "late")
	select {
	case msg := <-ch2:
		if msg.Payload != "in-flight" {
			t.Fatalf("got %q, want the message sent ahead of the unsubscribe confirmation", msg.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("message sent ahead of the unsubscribe confirmation was not delivered")
	}
	select {
	case msg := <-ch2:
		t.Fatalf("message %q delivered after the unsubscribe confirmation", msg.Payload)
	case <-time.After(50 * time.Millisecond):
	}

	// Draining the last subscriptions quiesces the connection once the
	// final UNSUBSCRIBE is confirmed: until then messages ahead of the
	// confirmation are still owed to the releasing handle.
	if err := h1.Unsubscribe(ctx); err != nil {
		t.Fatalf("h1 Unsubscribe all: %v", err)
	}
	fsc.expectCmd(t, "unsubscribe", "revived")
	if err := h2.Unsubscribe(ctx, "keep"); err != nil {
		t.Fatalf("h2 Unsubscribe keep: %v", err)
	}
	fsc.expectCmd(t, "unsubscribe", "keep")
	fsc.sendConfirm(t, "unsubscribe", "revived", 1)
	fsc.expectNoCmd(t, 50*time.Millisecond)
	fsc.sendConfirm(t, "unsubscribe", "keep", 0)
	fsc.expectClosed(t)

	// Only an explicit Close ends a handle.
	if err := h2.Close(); err != nil {
		t.Fatalf("h2 Close: %v", err)
	}
	if _, err := h2.Subscribe(ctx, "again"); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("Subscribe on closed handle = %v, want pool.ErrClosed", err)
	}
	expectChanClosed(t, ch2)

	// The next Subscribe redials lazily (un-parking the read loop).
	h3, err := m.Subscribe(ctx, "fresh")
	if err != nil {
		t.Fatalf("Subscribe after idle: %v", err)
	}
	ch3 := h3.Channel()
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "fresh")
	fsc2.sendConfirm(t, "subscribe", "fresh", 1)
	fsc2.sendMessage(t, "message", "fresh", "hello")
	if msg := recvMsg(t, ch3); msg.Payload != "hello" {
		t.Fatalf("got %q, want \"hello\"", msg.Payload)
	}
}

func TestManagerReconnect(t *testing.T) {
	ctx := context.Background()

	t.Run("BrokenConnRedialsAndReplays", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "ch1")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		if _, err := h.PSubscribe(ctx, "pat.*"); err != nil {
			t.Fatalf("PSubscribe: %v", err)
		}
		ch := h.Channel()

		fsc1 := srv.waitDial(t)
		fsc1.expectCmd(t, "subscribe", "ch1")
		fsc1.expectCmd(t, "psubscribe", "pat.*")

		// Sever the connection: the read loop reconnects and replays
		// every registered subscription on the fresh conn.
		_ = fsc1.conn.Close()
		fsc2 := srv.waitDial(t)
		fsc2.expectCmd(t, "subscribe", "ch1")
		fsc2.expectCmd(t, "psubscribe", "pat.*")
		fsc2.sendConfirm(t, "subscribe", "ch1", 1)
		fsc2.sendConfirm(t, "psubscribe", "pat.*", 2)

		fsc2.sendMessage(t, "message", "ch1", "back")
		if msg := recvMsg(t, ch); msg.Payload != "back" {
			t.Fatalf("got %q, want \"back\"", msg.Payload)
		}
	})

	t.Run("ShardOnlyReconnectReplays", func(t *testing.T) {
		// The shard registry replays like the other two: a reconnect
		// with only SSUBSCRIBE subscriptions must restore them (#3806
		// was exactly this hole — a shard-only reconnect resubscribed
		// nothing).
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.SSubscribe(ctx, "{a}ch")
		if err != nil {
			t.Fatalf("SSubscribe: %v", err)
		}
		ch := h.Channel()
		fsc1 := srv.waitDial(t)
		fsc1.expectCmd(t, "ssubscribe", "{a}ch")

		_ = fsc1.conn.Close()
		fsc2 := srv.waitDial(t)
		fsc2.expectCmd(t, "ssubscribe", "{a}ch")
		fsc2.sendConfirm(t, "ssubscribe", "{a}ch", 1)

		fsc2.sendMessage(t, "smessage", "{a}ch", "back")
		if msg := recvMsg(t, ch); msg.Payload != "back" {
			t.Fatalf("got %q, want \"back\"", msg.Payload)
		}
	})

	t.Run("DialFailureRetriesAndReportsViaHook", func(t *testing.T) {
		srv := newFakeServer()
		hookCalls := make(chan struct{}, 100)
		hooks := testHooks(srv)
		hooks.requestTopologyRefresh = func() {
			select {
			case hookCalls <- struct{}{}:
			default:
			}
		}
		m := NewManager(testConfig("node:6379"), hooks)
		t.Cleanup(func() { _ = m.Close() })

		if _, err := m.Subscribe(ctx, "ch1"); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		fsc1 := srv.waitDial(t)
		fsc1.expectCmd(t, "subscribe", "ch1")

		// Sever the conn while dials fail: every failed reconnect attempt
		// fires the hook (the cluster wires it to a topology reload).
		srv.setDialErr(errors.New("node is down"))
		_ = fsc1.conn.Close()
		select {
		case <-hookCalls:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the reconnect-failure hook")
		}

		// Once the node is back the loop converges and replays.
		srv.setDialErr(nil)
		fsc2 := srv.waitDial(t)
		fsc2.expectCmd(t, "subscribe", "ch1")
	})

	t.Run("ErrorReplyKeepsTheConn", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "ch1")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		bystander := m.NewHandle()
		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "ch1")
		fsc.sendConfirm(t, "subscribe", "ch1", 1)
		if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Channel != "ch1" {
			t.Fatalf("event = %#v, want the ch1 confirmation", sub)
		}
		if _, err := h.Subscribe(ctx, "denied"); err != nil {
			t.Fatalf("Subscribe denied: %v", err)
		}
		fsc.expectCmd(t, "subscribe", "denied")

		// A RESP error reply (e.g. NOPERM) is not treated as a broken
		// connection: no redial, the stream keeps working, and — since
		// the ledger attributes it to the rejected SUBSCRIBE — it is
		// delivered only to the handle that issued it.
		fsc.sendError(t, "NOPERM this user has no permissions")
		select {
		case fsc2 := <-srv.dialCh:
			t.Fatalf("unexpected reconnect to %q after an error reply", fsc2.addr)
		case <-time.After(100 * time.Millisecond):
		}
		if ev, ok := recvEvent(t, h.Events()).(error); !ok || !strings.Contains(ev.Error(), "NOPERM") {
			t.Fatalf("event = %#v, want the NOPERM error reply", ev)
		}
		select {
		case ev := <-bystander.Events():
			t.Fatalf("another handle's command error delivered to a bystander: %#v", ev)
		case <-time.After(100 * time.Millisecond):
		}

		// The message channel view skips the error and keeps delivering.
		ch := h.Channel()
		fsc.sendMessage(t, "message", "ch1", "still-alive")
		if msg := recvMsg(t, ch); msg.Payload != "still-alive" {
			t.Fatalf("got %q, want \"still-alive\"", msg.Payload)
		}
	})
}

// TestManagerUnsubscribeWriteFailureSelfHeals pins the failure path of
// an orphan unsubscribe: the removal happens before the fallible write,
// so a write error must drop the connection — the command may have
// partially reached the server, and a healthy conn would stay
// subscribed to names nobody owns while a retry would be a silent
// no-op. The next connect replays only what is still registered:
// exactly the state the caller asked for.
func TestManagerUnsubscribeWriteFailureSelfHeals(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.Subscribe(ctx, "ch1")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch1")
	fsc.sendConfirm(t, "subscribe", "ch1", 1)
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("first event = %#v, want the subscribe confirmation", sub)
	}

	// Pause the server's read loop right after it consumes the next
	// frame — a sacrificial ping — so the orphan UNSUBSCRIBE write then
	// blocks on the synchronous pipe and hits the write timeout.
	fsc.pauseAfterNext()
	if err := m.Ping(ctx); err != nil {
		t.Fatalf("arming ping: %v", err)
	}
	if err := h.Unsubscribe(ctx, "ch1"); err == nil {
		t.Fatal("Unsubscribe with a blocked write succeeded, want error")
	}
	fsc.paused.Store(false)

	// The synthesized confirmation was delivered before the failed
	// write.
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok ||
		sub.Kind != "unsubscribe" || sub.Channel != "ch1" || sub.Count != 0 {
		t.Fatalf("event = %#v, want unsubscribe ch1 count 0", sub)
	}

	// With nothing registered the manager stays disconnected (the read
	// loop parks idle); the next Subscribe redials, and the fresh
	// connection replays nothing beyond it — the handle is revivable.
	if _, err := h.Subscribe(ctx, "ch2"); err != nil {
		t.Fatalf("Subscribe after self-heal: %v", err)
	}
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch2")
	fsc2.expectNoCmd(t, 50*time.Millisecond)
}

// TestManagerRedirectReplyRequestsReload pins the stale-topology
// reaction: a MOVED reply to a fire-and-forget SSUBSCRIBE means the
// routing view is stale — the manager requests a refresh (the re-route
// sweep then moves the already-registered channel) while the reply
// still fans out and the connection stays up.
func TestManagerRedirectReplyRequestsReload(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	reloads := make(chan struct{}, 16)
	m := newTestManagerReload(t, srv, testConfig("node-a:6379"), func() {
		select {
		case reloads <- struct{}{}:
		default:
		}
	})
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.SSubscribe(ctx, "{a}ch")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "ssubscribe", "{a}ch")

	fsc.sendError(t, "MOVED 866 node-b:6379")
	select {
	case <-reloads:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the reload request")
	}
	if ev, ok := recvEvent(t, h.Events()).(error); !ok || !strings.Contains(ev.Error(), "MOVED") {
		t.Fatalf("event = %#v, want the MOVED error reply", ev)
	}
	select {
	case fsc2 := <-srv.dialCh:
		t.Fatalf("unexpected reconnect to %q after a MOVED reply", fsc2.addr)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestManagerAskReplyDoesNotRequestReload pins that ASK is not a
// stale-topology signal: it is a one-shot redirect for the duration of
// a slot migration, during which CLUSTER SLOTS still names the
// migrating source, so a reload would change nothing. The reply still
// reaches the issuer, the connection stays up, and the name stays
// Rejected: retryRejected re-sends it on its interval, and the retry
// that lands after the migration earns the MOVED that drives a reload.
func TestManagerAskReplyDoesNotRequestReload(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	reloads := make(chan struct{}, 16)
	cfg := testConfig("node-a:6379")
	cfg.SubscribeRetryInterval = 50 * time.Millisecond
	m := newTestManagerReload(t, srv, cfg, func() {
		select {
		case reloads <- struct{}{}:
		default:
		}
	})
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.SSubscribe(ctx, "{a}ch")
	if err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "ssubscribe", "{a}ch")

	fsc.sendError(t, "ASK 866 node-b:6379")
	if ev, ok := recvEvent(t, h.Events()).(error); !ok || !strings.Contains(ev.Error(), "ASK") {
		t.Fatalf("event = %#v, want the ASK error reply", ev)
	}
	// The name stays Rejected and is retried on the interval — on the
	// same connection, since the slot still belongs to this node.
	fsc.expectCmd(t, "ssubscribe", "{a}ch")
	// A reload request would have been made before the error event was
	// delivered, so these checks need no waiting.
	select {
	case <-reloads:
		t.Fatal("ASK reply requested a topology reload")
	default:
	}
	select {
	case fsc2 := <-srv.dialCh:
		t.Fatalf("unexpected reconnect to %q after an ASK reply", fsc2.addr)
	default:
	}

	// The migration completed meanwhile: the retry earns a MOVED, which
	// is the stale-topology signal.
	fsc.sendError(t, "MOVED 866 node-b:6379")
	select {
	case <-reloads:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the reload request after MOVED")
	}
}

// TestManagerSubscribeSelfHeals pins the contract for subscribe-time
// failures: clients hand out the PubSub without checking
// the subscribe error, so the intent must survive a failed dial and be
// replayed by the read loop once the node is back.
func TestManagerSubscribeSelfHeals(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))
	t.Cleanup(func() { _ = m.Close() })

	h := m.NewHandle()
	ch := h.Channel()

	srv.setDialErr(errors.New("node is down"))
	if _, err := h.Subscribe(ctx, "ch1"); err == nil {
		t.Fatal("Subscribe with failing dial succeeded, want error")
	}

	// The node comes back: the reconnect loop replays the registered
	// intent and delivery starts without any further caller action.
	srv.setDialErr(nil)
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch1")
	fsc.sendConfirm(t, "subscribe", "ch1", 1)
	fsc.sendMessage(t, "message", "ch1", "healed")
	if msg := recvMsg(t, ch); msg.Payload != "healed" {
		t.Fatalf("got %q, want \"healed\"", msg.Payload)
	}
}

// TestManagerSubscribeRollsBackFreshHandle pins the counterpart: a
// handle created by the failing Manager.Subscribe call itself is
// returned as nil, so nobody could consume or Close it — its
// registration must be rolled back, leaving the manager idle.
func TestManagerSubscribeRollsBackFreshHandle(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	srv.setDialErr(errors.New("node is down"))
	if _, err := m.Subscribe(ctx, "ch1"); err == nil {
		t.Fatal("Subscribe with failing dial succeeded, want error")
	}

	m.mu.Lock()
	handles, subs := len(m.handles), len(m.subscribers)
	m.mu.Unlock()
	if handles != 0 || subs != 0 {
		t.Fatalf("after rolled-back Subscribe: %d handles, %d subscriptions registered, want 0, 0", handles, subs)
	}
	if !m.CloseIfIdle() {
		t.Fatal("manager not idle after rolled-back Subscribe")
	}
}

// TestManagerSubscribeWriteFailureRollsBackFreshHandle is
// TestManagerSubscribeRollsBackFreshHandle for the other failure leg:
// the dial succeeds but the subscribe WRITE fails. The caller still gets
// (nil, err), so the fresh handle's registration must be rolled back —
// otherwise the reconnect replay would resubscribe channels nobody
// drains and the manager could never go idle.
func TestManagerSubscribeWriteFailureRollsBackFreshHandle(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig("node:6379")
	// Dials hand out a conn whose server end is already closed: the dial
	// itself succeeds, the subscribe write then fails.
	deadDial := func(ctx context.Context, addr string) (*pool.Conn, error) {
		client, server := net.Pipe()
		_ = server.Close()
		return pool.NewConn(client), nil
	}
	m := NewManager(cfg, funcHooks{
		newConn:           deadDial,
		shouldReplaceConn: testShouldHandoff,
		resolveAddress:    testResolveHandoff,
	})
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.Subscribe(ctx, "ch1")
	if err == nil {
		t.Fatal("Subscribe with failing write succeeded, want error")
	}
	if h != nil {
		t.Fatal("Subscribe returned a handle alongside the error, want nil")
	}

	m.mu.Lock()
	handles, subs := len(m.handles), len(m.subscribers)
	m.mu.Unlock()
	if handles != 0 || subs != 0 {
		t.Fatalf("after rolled-back Subscribe: %d handles, %d subscriptions registered, want 0, 0", handles, subs)
	}
	if !m.CloseIfIdle() {
		t.Fatal("manager not idle after rolled-back Subscribe")
	}
}

// TestManagerHandoff pins the maintenance-notification reaction: a
// connection marked for handoff (MOVING) makes the manager redirect to
// the handoff endpoint on the next read and replay the subscriptions
// there.
func TestManagerHandoff(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("old:6379"))

	h, err := m.Subscribe(ctx, "ch1")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	events := h.ChannelWithSubscriptions()

	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "ch1")
	fsc1.sendConfirm(t, "subscribe", "ch1", 1)
	expectSubscription(t, events, "subscribe", "ch1", 1)

	// The MOVING push handler marks the conn; the mark itself wakes the
	// manager (no frame needs to follow it).
	if err := fsc1.poolConn.MarkForHandoff("new:6379", 1); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}

	fsc2 := srv.waitDial(t)
	if fsc2.addr != "new:6379" {
		t.Fatalf("handoff redialed %q, want %q", fsc2.addr, "new:6379")
	}
	fsc2.expectCmd(t, "subscribe", "ch1")
	fsc1.expectClosed(t)

	// The redirect is sticky: a later reconnect also lands on the new
	// endpoint.
	_ = fsc2.conn.Close()
	fsc3 := srv.waitDial(t)
	if fsc3.addr != "new:6379" {
		t.Fatalf("post-handoff reconnect dialed %q, want %q", fsc3.addr, "new:6379")
	}
	fsc3.expectCmd(t, "subscribe", "ch1")

	fsc3.sendMessage(t, "message", "ch1", "moved")
	select {
	case ev := <-events:
		if msg, ok := ev.(*Message); !ok || msg.Payload != "moved" {
			t.Fatalf("got %#v, want message \"moved\"", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a message")
	}
}

// TestManagerShardedSlotSplit pins that multi-channel SSUBSCRIBE writes
// are split into one command per hash slot: a cluster server rejects a
// command spanning slots with CROSSSLOT even when it owns every slot
// involved.
func TestManagerShardedSlotSplit(t *testing.T) {
	ctx := context.Background()

	if s1, s2 := hashtag.Slot("{a}one"), hashtag.Slot("{b}one"); s1 == s2 {
		t.Fatalf("test channels share slot %d; pick different tags", s1)
	}

	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	if _, err := m.SSubscribe(ctx, "{a}one", "{a}two", "{b}one"); err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	fsc := srv.waitDial(t)

	// One command per slot, written in first-appearance order of the
	// channels: the server confirms in write order, so subscribers see
	// their confirmations in subscription order (pubsub_test.go's
	// sharded spec asserts it).
	fsc.expectCmd(t, "ssubscribe", "{a}one", "{a}two")
	fsc.expectCmd(t, "ssubscribe", "{b}one")
	fsc.expectNoCmd(t, 50*time.Millisecond)
}

func TestManagerPing(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	// Ping dials lazily.
	if err := m.Ping(ctx); err != nil {
		t.Fatalf("Ping without conn: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "ping")
	// Answer it: pongs are correlated to pings FIFO, so an unanswered
	// ping would misdirect the next pong (a real server answers every
	// PING).
	fsc.sendMessage(t, "pong", "")

	h, err := m.Subscribe(ctx, "ch1")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc.expectCmd(t, "subscribe", "ch1")

	if err := h.Ping(ctx, "payload"); err != nil {
		t.Fatalf("Ping with payload: %v", err)
	}
	fsc.expectCmd(t, "ping", "payload")

	// The pong reaches only the handle that pinged (on its raw Events
	// stream — Receive surfaces it; a subscriber never sees a pong it
	// didn't request).
	bystander := m.NewHandle().Events()
	fsc.sendMessage(t, "pong", "payload")
	if pong, ok := recvEvent(t, h.Events()).(*Pong); !ok || pong.Payload != "payload" {
		t.Fatalf("event = %#v, want *Pong with payload", pong)
	}
	select {
	case ev := <-bystander:
		t.Fatalf("pong delivered to a handle that did not ping: %#v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	// A manager-level ping (the health check's) has no waiter: its pong
	// is consumed silently.
	if err := m.Ping(ctx); err != nil {
		t.Fatalf("manager Ping: %v", err)
	}
	fsc.expectCmd(t, "ping")
	fsc.sendMessage(t, "pong", "")
	select {
	case ev := <-h.Events():
		t.Fatalf("health pong delivered to a subscriber: %#v", ev)
	case ev := <-bystander:
		t.Fatalf("health pong delivered to a bystander: %#v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestEmptyHandleCloseReleasesConn pins that closing a handle with no
// subscriptions releases the shared connection it dialed via Ping: the
// no-subscriber release must run even when Close's unsubscribe sweeps
// have nothing to write, else the conn — and the health-check traffic
// on it — would linger until the whole manager closes.
func TestEmptyHandleCloseReleasesConn(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	h := m.NewHandle()
	if err := h.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "ping")
	// Answer it like a real server would (pongs are correlated FIFO).
	fsc.sendMessage(t, "pong", "")

	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fsc.expectClosed(t)
}

// TestReadFailureNoSubscribersReleasesConn pins the no-subscriber leg
// of reconnect: a connection kept alive only by a ping-only handle
// (nothing registered) that breaks mid-read must be RELEASED, not left
// assigned — a stale assignment would keep the read loop retrying the
// dead socket forever, and a later Subscribe would write to the corpse
// (at a possibly handoff-outdated address) instead of dialing fresh.
// The wait below also crosses reconnect's no-subscriber branch with
// m.conn already nil (retries after the release), pinning that it
// tolerates having nothing to close.
func TestReadFailureNoSubscribersReleasesConn(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node:6379"))

	// A ping-only handle dials the shared connection without
	// registering any subscription.
	h := m.NewHandle()
	if err := h.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "ping")
	fsc1.sendMessage(t, "pong", "")
	waitForPong(t, h.Events())

	// Break the connection: the read loop's reconnect finds no
	// subscribers and must release the dead conn instead of keeping it.
	_ = fsc1.conn.Close()

	deadline := time.Now().Add(5 * time.Second)
	for {
		m.mu.RLock()
		released := m.conn.Load() == nil
		m.mu.RUnlock()
		if released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("dead connection stayed assigned after the no-subscriber reconnect")
		}
		time.Sleep(time.Millisecond)
	}

	// A later Subscribe must dial fresh rather than reuse the corpse.
	if _, err := m.Subscribe(ctx, "ch1"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch1")
}

// TestHealthCheckPingDoesNotRedial pins that the health checker's PING
// never dials: its conn snapshot and the ping run in separate critical
// sections, so the last unsubscribe can release the connection in
// between — a dialing ping would resurrect a connection with no
// subscribers that nothing ever closes, and whose own later pings keep
// it alive. The checker's ping (healthPing) must report errPubSubNoConn
// instead, and still ping normally on a live conn.
func TestHealthCheckPingDoesNotRedial(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")

	// The last handle's Close releases the shared connection.
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fsc.expectClosed(t)

	// The health-check ping landing after the release (the racy
	// interleaving this pins) must skip, not dial.
	if _, err := m.healthPing(ctx); !errors.Is(err, errPubSubNoConn) {
		t.Fatalf("non-dialing ping on a released conn = %v, want errPubSubNoConn", err)
	}
	select {
	case <-srv.dialCh:
		t.Fatal("health-check ping dialed a new connection on an idle manager")
	case <-time.After(100 * time.Millisecond):
	}

	// With a live connection the health-check ping writes as before.
	if _, err := m.Subscribe(ctx, "ch2"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch2")
	if _, err := m.healthPing(ctx); err != nil {
		t.Fatalf("non-dialing ping with a live conn: %v", err)
	}
	fsc2.expectCmd(t, "ping")
	// Answer it: the ping queued a nil pong slot that must consume its
	// pong (FIFO discipline).
	fsc2.sendMessage(t, "pong", "")
}

// TestManagerSlowConsumerBacklog pins the slow-consumer policy: with a
// handle's events buffer full and nobody consuming, further deliveries
// queue behind it without stalling the fan-out, and the consumer gets
// all of them, in order, once it reads. A second handle on another
// channel serves as an ordering fence: the single listen goroutine fans
// out FIFO, so receiving the fence message proves the burst fan-outs
// completed.
func TestManagerSlowConsumerBacklog(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	cfg := testConfig("node:6379")
	cfg.ChanSize = 2 // events buffer size: the confirmation and one message
	m := newTestManager(t, srv, cfg)

	slow, err := m.Subscribe(ctx, "slow")
	if err != nil {
		t.Fatalf("Subscribe slow: %v", err)
	}
	fence, err := m.Subscribe(ctx, "fence")
	if err != nil {
		t.Fatalf("Subscribe fence: %v", err)
	}
	fenceCh := fence.Channel()

	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "slow")
	fsc.expectCmd(t, "subscribe", "fence")
	fsc.sendConfirm(t, "subscribe", "slow", 1)
	fsc.sendConfirm(t, "subscribe", "fence", 2)

	// slow has no consumer yet: its confirmation and m1 fill its 2-slot
	// events buffer, m2..m50 queue in its backlog.
	for i := 1; i <= 50; i++ {
		fsc.sendMessage(t, "message", "slow", fmt.Sprintf("m%d", i))
	}
	fsc.sendMessage(t, "message", "fence", "done")

	if msg := recvMsg(t, fenceCh); msg.Payload != "done" {
		t.Fatalf("fence got %q, want \"done\"", msg.Payload)
	}

	slowCh := slow.Channel()
	for i := 1; i <= 50; i++ {
		if msg := recvMsg(t, slowCh); msg.Payload != fmt.Sprintf("m%d", i) {
			t.Fatalf("got %q, want m%d", msg.Payload, i)
		}
	}
	fsc.sendMessage(t, "message", "slow", "after")
	if msg := recvMsg(t, slowCh); msg.Payload != "after" {
		t.Fatalf("got %q, want \"after\"", msg.Payload)
	}
}

// TestManagerBacklogLimitDropsMessagesOnly pins the backlog cap: once a
// stalled handle has BacklogLimit bytes of messages queued, further
// messages are dropped, but confirmations still queue, in order.
func TestManagerBacklogLimitDropsMessagesOnly(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	cfg := testConfig("node:6379")
	cfg.ChanSize = 1
	cfg.BacklogLimit = 3 * messageSize(&Message{Channel: "lim", Payload: "m1"})
	rec := &dropRecorder{Recorder: otel.NoopRecorder()}
	cfg.Recorder = rec
	m := newTestManager(t, srv, cfg)

	h, err := m.Subscribe(ctx, "lim")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fence, err := m.Subscribe(ctx, "fence")
	if err != nil {
		t.Fatalf("Subscribe fence: %v", err)
	}
	fenceCh := fence.Channel()
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "lim")
	fsc.expectCmd(t, "subscribe", "fence")
	fsc.sendConfirm(t, "subscribe", "lim", 1) // fills the 1-slot buffer
	fsc.sendConfirm(t, "subscribe", "fence", 2)

	// m1..m3 fit the backlog, m4..m9 are dropped.
	for i := 1; i <= 9; i++ {
		fsc.sendMessage(t, "message", "lim", fmt.Sprintf("m%d", i))
	}
	if _, err := h.Subscribe(ctx, "lim2"); err != nil {
		t.Fatalf("Subscribe lim2: %v", err)
	}
	fsc.expectCmd(t, "subscribe", "lim2")
	fsc.sendConfirm(t, "subscribe", "lim2", 2)
	// The fan-out is FIFO: the fence message proves the burst was fanned
	// out before anything is read.
	fsc.sendMessage(t, "message", "fence", "done")
	recvMsg(t, fenceCh)
	if dropped := h.Dropped(); dropped != 6 {
		t.Fatalf("dropped %d messages, want 6 (confirmations do not count)", dropped)
	}
	waitUntil(t, "overflow metric after fan-out", func() bool { return rec.overflow.Load() >= 6 })
	if got := rec.overflow.Load(); got != 6 || rec.timeout.Load() != 0 {
		t.Fatalf("drop metrics: overflow=%d timeout=%d, want 6 and 0", got, rec.timeout.Load())
	}
	if dropped := fence.Dropped(); dropped != 0 {
		t.Fatalf("fence subscriber dropped %d messages, want 0", dropped)
	}

	var got []string
	for range 5 {
		switch ev := recvEvent(t, h.Events()).(type) {
		case *Subscription:
			got = append(got, ev.Kind+":"+ev.Channel)
		case *Message:
			got = append(got, ev.Payload)
		default:
			t.Fatalf("unexpected event %#v", ev)
		}
	}
	want := "subscribe:lim m1 m2 m3 subscribe:lim2"
	if strings.Join(got, " ") != want {
		t.Fatalf("events = %v, want %s", got, want)
	}
}

// TestManagerHealthCheck pins the health checker: a silent connection
// gets a PING after HealthCheckInterval, and a failing ping triggers a
// reconnect with the subscription replay.
func TestManagerHealthCheck(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoPong = true
	cfg := testConfig("node:6379")
	cfg.HealthCheckInterval = 20 * time.Millisecond
	cfg.WriteTimeout = 100 * time.Millisecond
	m := newTestManager(t, srv, cfg)

	if _, err := m.Subscribe(ctx, "hc"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "hc")

	// The idle connection is pinged after the interval.
	fsc1.expectCmd(t, "ping")

	// Pausing the server's reads leaves the pipe unread, so the next
	// health-check ping write hits its deadline; the failed ping makes
	// the health checker reconnect and replay the subscription.
	fsc1.paused.Store(true)
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "hc")
	fsc2.expectCmd(t, "ping")

	// The replaced conn was closed by the reconnect; resume its read
	// loop so it observes the close.
	fsc1.paused.Store(false)
	fsc1.expectClosed(t)
}

// TestHealthCheckRuntimeUpdates pins that UpdateHealthCheckInterval
// (WithChannelHealthCheckInterval) applies at runtime: a positive value
// revives a disabled checker, re-arms a running one immediately, and
// <= 0 parks it.
func TestHealthCheckRuntimeUpdates(t *testing.T) {
	ctx := context.Background()

	// setup subscribes one handle and hands back the handle plus the
	// server conn, with the subscribe command already consumed.
	setup := func(t *testing.T, interval time.Duration) (PubSuber, *fakeServerConn) {
		t.Helper()
		srv := newFakeServer()
		srv.autoPong = true
		cfg := testConfig("node:6379")
		cfg.HealthCheckInterval = interval
		m := newTestManager(t, srv, cfg)

		h, err := m.Subscribe(ctx, "hc")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "hc")
		// Confirm like a real server would: the exact command sequences
		// asserted below assume a settled subscription.
		fsc.sendConfirm(t, "subscribe", "hc", 1)
		return h, fsc
	}

	// expectQuiet drains straggler pings (a tick already fired when the
	// update landed) and then requires 300ms of silence.
	expectQuiet := func(t *testing.T, fsc *fakeServerConn) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case cmd := <-fsc.cmds:
				if len(cmd) == 0 || cmd[0] != "ping" {
					t.Fatalf("unexpected command %v", cmd)
				}
			case <-time.After(300 * time.Millisecond):
				return
			case <-deadline:
				t.Fatal("health checker kept pinging after being disabled")
			}
		}
	}

	t.Run("ReviveDisabled", func(t *testing.T) {
		h, fsc := setup(t, -1) // health check disabled: the checker parks
		h.Channel(func(c PubSubConfiger) {
			c.UpdateHealthCheckInterval(30 * time.Millisecond)
		})
		fsc.expectCmd(t, "ping")
	})

	t.Run("RetuneRunning", func(t *testing.T) {
		// Armed for an hour — only the cfgChanged wake can re-arm it in
		// time for the expectCmd's window.
		h, fsc := setup(t, time.Hour)
		h.Channel(func(c PubSubConfiger) {
			c.UpdateHealthCheckInterval(30 * time.Millisecond)
		})
		fsc.expectCmd(t, "ping")
	})

	t.Run("DisableRunning", func(t *testing.T) {
		h, fsc := setup(t, 20*time.Millisecond)
		fsc.expectCmd(t, "ping") // the checker is live
		h.Channel(func(c PubSubConfiger) {
			c.UpdateHealthCheckInterval(-1)
		})
		expectQuiet(t, fsc)
	})
}

// TestPingTimeoutAppliesAtRuntime pins that UpdatePingTimeout
// (WithChannelPingTimeout) bounds the health-check ping: with the pipe
// parked, only the ping's context deadline can fail the blocked write,
// and the failed ping makes the checker reconnect. Both the configured
// PingTimeout and the WriteTimeout are far beyond the test's 5s
// patience, so a reconnect dial within it proves the runtime update took
// effect.
func TestPingTimeoutAppliesAtRuntime(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoPong = true
	cfg := testConfig("node:6379")
	cfg.HealthCheckInterval = 20 * time.Millisecond
	cfg.WriteTimeout = 30 * time.Second
	cfg.PingTimeout = 30 * time.Second
	m := newTestManager(t, srv, cfg)

	h, err := m.Subscribe(ctx, "pt")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "pt")
	// Confirm like a real server would.
	fsc1.sendConfirm(t, "subscribe", "pt", 1)

	h.Channel(func(c PubSubConfiger) {
		c.UpdatePingTimeout(50 * time.Millisecond)
	})

	// Park the pipe: the next ping write blocks until its context — the
	// updated PingTimeout — expires; the checker then reconnects and
	// replays the subscription.
	fsc1.paused.Store(true)
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "pt")

	// The replaced conn was closed by the reconnect; resume its read
	// loop so it observes the close.
	fsc1.paused.Store(false)
	fsc1.expectClosed(t)
}

// TestReconnectTimeoutAppliesAtRuntime pins that UpdateReconnectTimeout
// (WithChannelReconnectTimeout) bounds the health checker's re-dial:
// with the dial gate shut, only the reconnect context's deadline can
// fail the dial, and the failed reconnect fires the onReconnectFailure
// hook. The configured 30s ReconnectTimeout is far beyond the test's 5s
// patience, so the hook firing within it proves the runtime update took
// effect.
func TestReconnectTimeoutAppliesAtRuntime(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoPong = true
	cfg := testConfig("node:6379")
	cfg.HealthCheckInterval = 20 * time.Millisecond
	cfg.PingTimeout = 50 * time.Millisecond
	cfg.WriteTimeout = 30 * time.Second
	cfg.ReconnectTimeout = 30 * time.Second

	hookFired := make(chan struct{}, 16)
	m := newTestManagerReload(t, srv, cfg, func() {
		select {
		case hookFired <- struct{}{}:
		default:
		}
	})

	h, err := m.Subscribe(ctx, "rt")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "rt")
	// Confirm like a real server would.
	fsc1.sendConfirm(t, "subscribe", "rt", 1)

	h.Channel(func(c PubSubConfiger) {
		c.UpdateReconnectTimeout(50 * time.Millisecond)
	})

	// Gate future dials shut, then park the pipe: the next health-check
	// ping write fails (PingTimeout), the checker reconnects, and its
	// dial parks at the gate until the reconnect context — the updated
	// ReconnectTimeout — expires.
	gate := make(chan struct{})
	srv.setDialGate(gate)
	// Release every parked dial on the way out so the cleanup's Close
	// isn't held up by a dial still waiting out its reconnect deadline.
	defer close(gate)

	fsc1.paused.Store(true)
	defer fsc1.paused.Store(false)

	srv.waitGateHit(t)
	select {
	case <-hookFired:
		// The gated dial was aborted by the reconnect deadline.
	case <-time.After(5 * time.Second):
		t.Fatal("reconnect not bounded by the updated ReconnectTimeout")
	}
}

// TestCloseSubscribeRaceLeavesNoOrphan pins that Close detaches the
// handle from all namespaces and marks it closed in one critical
// section: a Subscribe racing Close must either land before the sweep
// (and be removed by it) or observe the closed handle and fail — it
// must never register on a dying handle, which would leave an orphan
// registry entry nobody drains and keep the manager from going idle.
func TestCloseSubscribeRaceLeavesNoOrphan(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))

	for i := range 200 {
		// Every iteration redials (Close releases the idle conn): drain
		// the dial channel so a full buffer can't block a dial mid-lock.
	drain:
		for {
			select {
			case <-srv.dialCh:
			default:
				break drain
			}
		}

		h, err := m.Subscribe(ctx, "seed")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = h.Subscribe(ctx, "raced")
		}()
		go func() {
			defer wg.Done()
			_ = h.Close()
		}()
		wg.Wait()

		m.mu.Lock()
		orphans := len(m.subscribers)
		m.mu.Unlock()
		if orphans != 0 {
			t.Fatalf("iteration %d: %d orphan registry entrie(s) survived Close", i, orphans)
		}
	}
}

// TestReadFailureReconnectBounded pins that the read loop's reconnect
// after a broken read is bounded by ReconnectTimeout. That reconnect
// dials while holding the manager lock, so an unbounded dial would
// block Subscribe and Close for as long as the dialer takes: with the
// dial gate shut, only the reconnect context's deadline can fail the
// dial, and the failed reconnect fires the onReconnectFailure hook.
func TestReadFailureReconnectBounded(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	cfg := testConfig("node:6379")
	cfg.ReconnectTimeout = 50 * time.Millisecond

	hookFired := make(chan struct{}, 16)
	m := newTestManagerReload(t, srv, cfg, func() {
		select {
		case hookFired <- struct{}{}:
		default:
		}
	})

	if _, err := m.Subscribe(ctx, "rb"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "rb")
	fsc.sendConfirm(t, "subscribe", "rb", 1)

	// Gate future dials shut, then break the conn: the manager's read
	// fails, the read loop reconnects, and its dial parks at the gate
	// until the reconnect deadline expires.
	gate := make(chan struct{})
	srv.setDialGate(gate)
	// Release every parked dial on the way out so the cleanup's Close
	// isn't held up by a dial still waiting out its reconnect deadline.
	defer close(gate)
	_ = fsc.conn.Close()

	srv.waitGateHit(t)
	select {
	case <-hookFired:
		// The gated dial was aborted by the reconnect deadline.
	case <-time.After(5 * time.Second):
		t.Fatal("read-failure reconnect not bounded by ReconnectTimeout")
	}
}

// TestManagerLevelUnsubscribe pins the manager-level (all handles)
// unsubscribe variants and the reconnect-failure hook setter.
func TestManagerLevelUnsubscribe(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	hookCalls := make(chan struct{}, 100)
	m := newTestManagerReload(t, srv, testConfig("node:6379"), func() {
		select {
		case hookCalls <- struct{}{}:
		default:
		}
	})

	h1, err := m.Subscribe(ctx, "x")
	if err != nil {
		t.Fatalf("Subscribe h1: %v", err)
	}
	ch1 := h1.Channel()
	h2, err := m.Subscribe(ctx, "x")
	if err != nil {
		t.Fatalf("Subscribe h2: %v", err)
	}
	if _, err := h2.Subscribe(ctx, "y"); err != nil {
		t.Fatalf("Subscribe y: %v", err)
	}
	if _, err := h2.PSubscribe(ctx, "p.*"); err != nil {
		t.Fatalf("PSubscribe: %v", err)
	}
	if _, err := h2.SSubscribe(ctx, "s1"); err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}

	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "x")
	fsc.expectCmd(t, "subscribe", "x")
	fsc.expectCmd(t, "subscribe", "y")
	fsc.expectCmd(t, "psubscribe", "p.*")
	fsc.expectCmd(t, "ssubscribe", "s1")

	// Manager-level Unsubscribe removes the channel from every handle:
	// one server-side UNSUBSCRIBE for the last live owner (h1 leaves
	// synthetically, its channel stays open).
	if err := m.Unsubscribe(ctx, "x"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	fsc.expectCmd(t, "unsubscribe", "x")
	fsc.sendConfirm(t, "unsubscribe", "x", 3)
	select {
	case _, ok := <-ch1:
		if !ok {
			t.Fatal("h1 channel closed by an unsubscribe (only Close ends it)")
		}
	case <-time.After(50 * time.Millisecond):
	}

	// No names means every pattern of every handle.
	if err := m.PUnsubscribe(ctx); err != nil {
		t.Fatalf("PUnsubscribe: %v", err)
	}
	fsc.expectCmd(t, "punsubscribe", "p.*")
	fsc.sendConfirm(t, "punsubscribe", "p.*", 2)

	if err := m.SUnsubscribe(ctx, "s1"); err != nil {
		t.Fatalf("SUnsubscribe: %v", err)
	}
	fsc.expectCmd(t, "sunsubscribe", "s1")
	fsc.sendConfirm(t, "sunsubscribe", "s1", 1)

	// h2 still owns "y", so the connection stays up and the
	// reconnect-failure hook fires when it breaks while dials fail.
	srv.setDialErr(errors.New("node is down"))
	_ = fsc.conn.Close()
	select {
	case <-hookCalls:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the reconnect-failure hook")
	}
	srv.setDialErr(nil)
}

// TestManagerPumpExitsOnClose pins the pump lifecycle: a pump parked on
// a send to an abandoned consumer channel must exit when the handle
// closes — nobody will ever drain the channel, so without the done
// signal the goroutine (and its backlog) would leak per closed PubSub.
func TestManagerPumpExitsOnClose(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))
	t.Cleanup(func() { _ = m.Close() })

	h, err := m.Subscribe(ctx, "ch1")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch1")

	ch := h.Channel(func(c PubSubConfiger) { c.UpdateChannelSize(1) })

	// One message fills the consumer buffer, the next parks the pump on
	// the blocking send; the consumer never reads.
	for range 3 {
		fsc.sendMessage(t, "message", "ch1", "unread")
	}
	waitUntil(t, "the pump to park on the full channel", func() bool {
		return len(ch) == 1 && pumpGoroutines() >= 1
	})

	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitUntil(t, "the pump goroutine to exit", func() bool {
		return pumpGoroutines() == 0
	})
}

// pumpGoroutines counts live consumer-pump goroutines in a full stack
// dump — exact, unlike a runtime.NumGoroutine baseline, which drifts
// with unrelated goroutines winding down from other tests.
func pumpGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "internal/pubsub.pump[")
}

// waitUntil polls cond until it holds or a 5s deadline expires.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestManagerClosedGuards pins that Ping and ClientSetName refuse to
// run on a closed manager or a closed handle — dialing after Close
// would create a connection nothing can ever close again.
func TestManagerClosedGuards(t *testing.T) {
	ctx := context.Background()

	t.Run("ManagerClosed", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := m.Ping(ctx); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("Ping after Close = %v, want pool.ErrClosed", err)
		}
		if err := m.ClientSetName(ctx, "name"); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("ClientSetName after Close = %v, want pool.ErrClosed", err)
		}
		select {
		case fsc := <-srv.dialCh:
			t.Fatalf("a dial reached the server after Close (addr %s)", fsc.addr)
		default:
		}
	})

	t.Run("HandleClosed", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))
		t.Cleanup(func() { _ = m.Close() })

		h := m.NewHandle()
		if err := h.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := h.Ping(ctx); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("Ping on closed handle = %v, want pool.ErrClosed", err)
		}
		if err := h.ClientSetName(ctx, "name"); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("ClientSetName on closed handle = %v, want pool.ErrClosed", err)
		}
	})
}

func TestManagerClose(t *testing.T) {
	ctx := context.Background()

	t.Run("CloseTearsEverythingDown", func(t *testing.T) {
		srv := newFakeServer()
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "ch1")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		ch := h.Channel()
		fsc := srv.waitDial(t)
		fsc.expectCmd(t, "subscribe", "ch1")

		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fsc.expectClosed(t)
		expectChanClosed(t, ch)

		if _, err := m.Subscribe(ctx, "again"); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("Subscribe after Close = %v, want pool.ErrClosed", err)
		}
		if err := m.Close(); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("second Close = %v, want pool.ErrClosed", err)
		}
	})

	t.Run("CloseIfIdle", func(t *testing.T) {
		srv := newFakeServer()
		srv.autoConfirm = true
		m := newTestManager(t, srv, testConfig("node:6379"))

		h, err := m.Subscribe(ctx, "ch1")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		srv.waitDial(t)

		if m.CloseIfIdle() {
			t.Fatal("CloseIfIdle closed a manager with live subscriptions")
		}
		if err := h.Close(); err != nil {
			t.Fatalf("handle Close: %v", err)
		}
		// The close wrote an UNSUBSCRIBE whose confirmation completes
		// the deregistration asynchronously; idle follows.
		deadline := time.Now().Add(5 * time.Second)
		for !m.CloseIfIdle() {
			if time.Now().After(deadline) {
				t.Fatal("CloseIfIdle never closed the drained manager")
			}
			time.Sleep(5 * time.Millisecond)
		}
		if _, err := m.Subscribe(ctx, "again"); !errors.Is(err, pool.ErrClosed) {
			t.Fatalf("Subscribe after CloseIfIdle = %v, want pool.ErrClosed", err)
		}
	})
}

// TestHandoffDropsStaleProtocolFrames pins that a frame read from a
// handed-off connection is not settled against the replacement's
// ledger: an in-flight subscribe confirmation from the old socket must
// not mark a name Subscribed that the new node never confirmed (a later
// rejection would then never be retried) nor consume a replay waiter.
func TestHandoffDropsStaleProtocolFrames(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	cfg := testConfig("node-a:6379")
	cfg.SubscribeRetryInterval = 50 * time.Millisecond
	m := newTestManager(t, srv, cfg)

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "ch")
	fsc1.sendConfirm(t, "subscribe", "ch", 1)
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	// ch2's confirmation is still in flight when the handoff lands.
	if _, err := h.Subscribe(ctx, "ch2"); err != nil {
		t.Fatalf("Subscribe ch2: %v", err)
	}
	fsc1.expectCmd(t, "subscribe", "ch2")
	if err := fsc1.poolConn.MarkForHandoff("node-b:6379", 1); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}
	fsc1.sendConfirm(t, "subscribe", "ch2", 2)

	// The read loop reconnects to the handoff endpoint and replays the
	// registry (one subscribe carrying both names, map order).
	fsc2 := srv.waitDial(t)
	if fsc2.addr != "node-b:6379" {
		t.Fatalf("handoff dialed %q, want node-b:6379", fsc2.addr)
	}
	replay := fsc2.waitCmd(t)
	if replay[0] != "subscribe" || len(replay) != 3 ||
		!slices.Contains(replay[1:], "ch") || !slices.Contains(replay[1:], "ch2") {
		t.Fatalf("replay command = %v, want subscribe with ch and ch2", replay)
	}

	// The new node rejects the replay: both names must be Rejected — the
	// stale confirmation from the old socket must not have marked ch2
	// Subscribed — so the retry re-sends BOTH, one by one.
	fsc2.sendError(t, "NOPERM this user has no permissions")
	resent := map[string]bool{}
	for range 2 {
		cmd := fsc2.waitCmd(t)
		if len(cmd) != 2 || cmd[0] != "subscribe" {
			t.Fatalf("retry sent %v, want a single-name subscribe", cmd)
		}
		resent[cmd[1]] = true
	}
	if !resent["ch"] || !resent["ch2"] {
		t.Fatalf("retry re-sent %v, want ch and ch2", resent)
	}
}

// TestHandoffKeepsLeavingConnection pins that a planned retirement (a
// handoff mark) of a connection left with only an UNSUBSCRIBE in flight
// does not drop it as idle: the releasing handle still gets every
// message published ahead of the confirmation, then the server's
// confirmation, after which the connection is released — nothing is
// subscribed, so nothing redials.
func TestHandoffKeepsLeavingConnection(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	m := newTestManager(t, srv, testConfig("node-a:6379"))

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	fsc.sendConfirm(t, "subscribe", "ch", 1)
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	if err := h.Unsubscribe(ctx, "ch"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	fsc.expectCmd(t, "unsubscribe", "ch")
	if err := fsc.poolConn.MarkForHandoff("node-b:6379", 1); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}
	// Each frame read consults the retirement; the first must not drop
	// the connection out from under the second.
	fsc.sendMessage(t, "message", "ch", "in-flight-1")
	fsc.sendMessage(t, "message", "ch", "in-flight-2")
	fsc.sendConfirm(t, "unsubscribe", "ch", 0)

	for _, want := range []string{"in-flight-1", "in-flight-2"} {
		msg, ok := recvEvent(t, h.Events()).(*Message)
		if !ok || msg.Payload != want {
			t.Fatalf("got %#v, want message %q ahead of the unsubscribe confirmation", msg, want)
		}
	}
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Kind != "unsubscribe" || sub.Channel != "ch" {
		t.Fatalf("got %#v, want the unsubscribe ch confirmation", sub)
	}

	for deadline := time.Now().Add(5 * time.Second); m.conn.Load() != nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("connection not released after the last confirmation")
		}
	}
	select {
	case fsc2 := <-srv.dialCh:
		t.Fatalf("nothing subscribed, yet the handoff redialed to %q", fsc2.addr)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestCloseIfIdleSparesLiveEmptyHandles pins that idleness means no
// live handles, not just empty registries: a handle without
// subscriptions (NewHandle, or fully unsubscribed) is an open
// subscriber view that only its own Close may end.
func TestCloseIfIdleSparesLiveEmptyHandles(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))

	h := m.NewHandle()
	if m.CloseIfIdle() {
		t.Fatal("CloseIfIdle closed a manager with a live handle")
	}

	// The spared handle stays usable.
	if _, err := h.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe on spared handle: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")

	// Unsubscribing everything empties the registries, but the handle
	// is still open: the manager remains non-idle.
	if err := h.Unsubscribe(ctx, "ch"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if m.CloseIfIdle() {
		t.Fatal("CloseIfIdle closed a manager with a live unsubscribed handle")
	}

	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !m.CloseIfIdle() {
		t.Fatal("CloseIfIdle left a manager with no live handles open")
	}
}

// TestStaleConnErrorReplyDiscarded pins the stale-source guard in
// receive: an error reply read from a connection the manager has
// already retired — a foreground drop can land between the reader's
// ReadReply and its routing lock — settles nothing and reaches no
// handle, because the retired session's command fates are obsolete.
func TestStaleConnErrorReplyDiscarded(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	bystander := m.NewHandle()
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "ch")
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("event = %#v, want the subscribe confirmation", sub)
	}

	// Retire the connection out from under the blocked reader without
	// closing the pipe: the error frame below then arrives from a conn
	// that is no longer the manager's, exactly as when a drop lands
	// between the reader's ReadReply and its routing lock.
	m.mu.Lock()
	m.conn.Store(nil)
	m.mu.Unlock()

	fsc1.sendError(t, "NOPERM this user has no permissions")

	// The reader discards the stale error; its next receive sees no
	// conn and reconnects with the replay.
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch")

	// The replay confirmation is h's next event — a fanned-out stale
	// error would have preceded it.
	if sub, ok := recvEvent(t, h.Events()).(*Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("event = %#v, want the replay confirmation, not the stale error", sub)
	}
	select {
	case ev := <-bystander.Events():
		t.Fatalf("stale error delivered to a bystander: %#v", ev)
	default:
	}
}

// TestManagerCloseClearsHandleOwnership pins that the manager's
// teardown leaves no handle owning anything: a caller retaining a
// handle across the client's Close must not read back names the
// manager has already dropped along with the connection. (A handle's
// own Close detaches its names one by one on the way out; the
// manager's teardown closes handles wholesale.)
func TestManagerCloseClearsHandleOwnership(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	m := newTestManager(t, srv, testConfig("node:6379"))

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := h.PSubscribe(ctx, "p.*"); err != nil {
		t.Fatalf("PSubscribe: %v", err)
	}
	if _, err := h.SSubscribe(ctx, "sch"); err != nil {
		t.Fatalf("SSubscribe: %v", err)
	}
	srv.waitDial(t)
	if c, p, s := h.Subscriptions(); len(c) != 1 || len(p) != 1 || len(s) != 1 {
		t.Fatalf("Subscriptions before Close = %v %v %v, want one name each", c, p, s)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if c, p, s := h.Subscriptions(); len(c)+len(p)+len(s) != 0 {
		t.Fatalf("Subscriptions after the manager closed = %v %v %v, want none", c, p, s)
	}
	// Closing a handle of a closed manager stays a nil no-op.
	if err := h.Close(); err != nil {
		t.Fatalf("handle Close after the manager closed = %v, want nil", err)
	}
}

// TestUnparsableFrameIsSkipped pins that a frame the parser rejects is
// logged and skipped, not treated as a connection error: the connection
// stays, and the next frames are delivered at once instead of after
// listen's reconnect backoff (long here, so a backoff would show).
func TestUnparsableFrameIsSkipped(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	cfg := testConfig("node:6379")
	cfg.MinRetryBackoff = 5 * time.Second
	cfg.ReconnectMaxBackoff = 5 * time.Second
	m := newTestManager(t, srv, cfg)

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	// Unknown kinds, one after another: with the old error path, the
	// second would already sleep out the backoff.
	for range 3 {
		fsc.write(t, "*2\r\n$7\r\nunknown\r\n$1\r\nx\r\n")
	}
	fsc.sendMessage(t, "message", "ch", "after")
	select {
	case ev := <-h.Events():
		if msg, ok := ev.(*Message); !ok || msg.Payload != "after" {
			t.Fatalf("event = %#v, want the message after the skipped frames", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("message after unparsable frames was not delivered promptly")
	}
	select {
	case fsc2 := <-srv.dialCh:
		t.Fatalf("an unparsable frame reconnected to %q", fsc2.addr)
	default:
	}
}

// TestCloseInterruptsListenBackoff pins that Close ends the listen
// goroutine even while it sleeps out the reconnect backoff, instead of
// leaving it parked for up to ReconnectMaxBackoff.
func TestCloseInterruptsListenBackoff(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	cfg := testConfig("node:6379")
	cfg.MinRetryBackoff = 30 * time.Second
	cfg.ReconnectMaxBackoff = 30 * time.Second
	m := newTestManager(t, srv, cfg)

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	// Lose the connection with every redial failing: listen keeps
	// erroring and backs off.
	srv.mu.Lock()
	srv.dialErr = errors.New("dial refused")
	srv.mu.Unlock()
	_ = fsc.conn.Close()
	time.Sleep(200 * time.Millisecond)

	frame := fmt.Sprintf("(*Manager).listen(%p", m)
	listening := func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		return strings.Contains(string(buf[:n]), frame)
	}
	if !listening() {
		t.Fatal("listen goroutine not found before Close")
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitUntil(t, "listen to exit after Close", func() bool { return !listening() })
}

// TestCloseWithListenFirstClosesConnOnce pins that Close tears the
// connection down once even when the listen goroutine wins the lock:
// Close closes the connection before taking the lock, the pending read
// fails, and listen must leave the teardown to Close instead of
// dropping (and closing) the connection again.
func TestCloseWithListenFirstClosesConnOnce(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	var closes atomic.Int32
	m := NewManager(testConfig("node:6379"), funcHooks{
		newConn: srv.dial,
		closeConn: func(cn *pool.Conn) error {
			_ = cn.Close()
			if closes.Add(1) == 1 {
				// Let listen see the read error and take the lock first.
				time.Sleep(50 * time.Millisecond)
			}
			return nil
		},
	})

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if n := closes.Load(); n != 1 {
		t.Fatalf("connection closed %d times, want once", n)
	}
}

// TestCloseReportsConnCloseError pins that Close reports the error of
// closing the shared connection. Close closes it before taking the lock
// and the teardown must not close it again: like pool.Conn.Close, a
// repeat close returns nil, and the real error would be lost.
func TestCloseReportsConnCloseError(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	errClose := errors.New("close failed")
	var closes atomic.Int32
	m := NewManager(testConfig("node:6379"), funcHooks{
		newConn: srv.dial,
		closeConn: func(cn *pool.Conn) error {
			_ = cn.Close()
			if closes.Add(1) == 1 {
				return errClose
			}
			return nil
		},
	})

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	if err := m.Close(); !errors.Is(err, errClose) {
		t.Fatalf("Close = %v, want the connection's close error", err)
	}
	if n := closes.Load(); n != 1 {
		t.Fatalf("connection closed %d times, want once", n)
	}
	if err := m.Close(); !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("second Close = %v, want pool.ErrClosed", err)
	}
}
