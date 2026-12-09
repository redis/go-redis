package pubsub

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// newReAuthTestManager is a manager over srv whose connections report
// RESP3 when resp3 is set, and that retires the connection stored in
// retire (see RecheckConn). Naming the connection, not "whatever is
// live", keeps a frame on its replacement from retiring that one too.
func newReAuthTestManager(t *testing.T, srv *fakeServer, resp3 bool, retire *atomic.Pointer[pool.Conn]) *Manager {
	t.Helper()
	hooks := testHooks(srv)
	hooks.newConn = func(ctx context.Context, addr string) (*pool.Conn, error) {
		cn, err := srv.dial(ctx, addr)
		if err == nil {
			cn.SetResp3(resp3)
		}
		return cn, err
	}
	hooks.shouldReplaceConn = func(cn *pool.Conn) bool { return cn == retire.Load() || cn.ShouldHandoff() }
	cfg := testConfig("node-a:6379")
	cfg.RESP2 = !resp3
	m := NewManager(cfg, hooks)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// A re-auth callback is taken from the connection it was scheduled for.
// If the manager replaced the connection before the callback runs, the
// AUTH must not be sent to the replacement, which authenticated when it
// was dialed (issue #4302). The current connection's callback still
// writes AUTH in place, and its +OK reply is consumed silently.
func TestReAuthSkipsReplacedConnection(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	var retire atomic.Pointer[pool.Conn]
	m := newReAuthTestManager(t, srv, true, &retire)

	h, err := m.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "ch")
	waitForConfirmation(t, h.Events(), "subscribe", "ch")

	staleReAuth := fsc1.poolConn.GetPubSubReAuth()
	if staleReAuth == nil {
		t.Fatal("first connection has no re-auth callback")
	}

	retire.Store(fsc1.poolConn)
	m.RecheckConn()
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch")
	fsc1.expectClosed(t)

	if err := staleReAuth("user", "old-pass"); err != nil {
		t.Fatalf("stale re-auth: %v", err)
	}
	fsc2.expectNoCmd(t, 50*time.Millisecond)

	current := fsc2.poolConn.GetPubSubReAuth()
	if current == nil {
		t.Fatal("replacement connection has no re-auth callback")
	}
	if err := current("user", "new-pass"); err != nil {
		t.Fatalf("current re-auth: %v", err)
	}
	fsc2.expectCmd(t, "auth", "user", "new-pass")

	// The +OK reply must not surface as a subscriber event.
	fsc2.write(t, "+OK\r\n")
	fsc2.sendMessage(t, "message", "ch", "after-auth")
	for {
		ev := recvEvent(t, h.Events())
		if _, ok := ev.(*Subscription); ok {
			continue // the replay's confirmation
		}
		if msg, ok := ev.(*Message); !ok || msg.Payload != "after-auth" {
			t.Fatalf("event after AUTH reply = %#v, want the message", ev)
		}
		break
	}
}

// A password-only credential sends the single-argument AUTH.
func TestReAuthPasswordOnly(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	var retire atomic.Pointer[pool.Conn]
	m := newReAuthTestManager(t, srv, true, &retire)

	if _, err := m.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")

	if err := fsc.poolConn.GetPubSubReAuth()("", "secret"); err != nil {
		t.Fatalf("re-auth: %v", err)
	}
	fsc.expectCmd(t, "auth", "secret")
}

// A subscribed RESP2 connection cannot run AUTH: new credentials replace
// the connection instead, and the replacement resubscribes.
func TestReAuthRESP2ReplacesConnection(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	var retire atomic.Pointer[pool.Conn]
	m := newReAuthTestManager(t, srv, false, &retire)

	if _, err := m.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc1 := srv.waitDial(t)
	fsc1.expectCmd(t, "subscribe", "ch")

	if err := fsc1.poolConn.GetPubSubReAuth()("user", "pass"); err != nil {
		t.Fatalf("re-auth: %v", err)
	}
	fsc2 := srv.waitDial(t)
	fsc2.expectCmd(t, "subscribe", "ch")
	fsc1.expectClosed(t)
}

// ReAuth on a closed manager reports ErrClosed.
func TestReAuthClosedManager(t *testing.T) {
	ctx := context.Background()
	srv := newFakeServer()
	srv.autoConfirm = true
	var retire atomic.Pointer[pool.Conn]
	m := newReAuthTestManager(t, srv, true, &retire)

	if _, err := m.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fsc := srv.waitDial(t)
	fsc.expectCmd(t, "subscribe", "ch")
	reAuth := fsc.poolConn.GetPubSubReAuth()
	_ = m.Close()
	if err := reAuth("user", "pass"); err != pool.ErrClosed {
		t.Fatalf("re-auth after Close = %v, want pool.ErrClosed", err)
	}
}

// expectNoDial asserts the manager dials no new connection within d.
func expectNoDial(t *testing.T, srv *fakeServer, d time.Duration) {
	t.Helper()
	select {
	case fsc := <-srv.dialCh:
		t.Fatalf("unexpected dial to %q", fsc.addr)
	case <-time.After(d):
	}
}

// While an in-place AUTH reply is pending, an error reply to a SUBSCRIBE
// (here NOPERM) is attributed by the reply ledger to that SUBSCRIBE, not
// to the AUTH: only the subscriber that issued it hears it, the AUTH's
// +OK is still consumed silently, the pong after it reaches its own
// waiter, and the connection is kept. This is the case the old engine
// guessed at with authPending (issue #4302), in both write orders.
func TestReAuthKeepsSubscribeErrorAttribution(t *testing.T) {
	for _, authFirst := range []bool{false, true} {
		name := "subscribe before auth"
		if authFirst {
			name = "auth before subscribe"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			srv := newFakeServer() // no autoConfirm: the test answers by hand
			var retire atomic.Pointer[pool.Conn]
			m := newReAuthTestManager(t, srv, true, &retire)

			a, err := m.Subscribe(ctx, "cha")
			if err != nil {
				t.Fatalf("Subscribe cha: %v", err)
			}
			fsc := srv.waitDial(t)
			fsc.expectCmd(t, "subscribe", "cha")
			fsc.sendConfirm(t, "subscribe", "cha", 1)
			waitForConfirmation(t, a.Events(), "subscribe", "cha")

			reAuth := func() {
				t.Helper()
				if err := fsc.poolConn.GetPubSubReAuth()("user", "pass"); err != nil {
					t.Fatalf("re-auth: %v", err)
				}
				fsc.expectCmd(t, "auth", "user", "pass")
			}
			subscribeSecret := func() PubSuber {
				t.Helper()
				b, err := m.Subscribe(ctx, "secret")
				if err != nil {
					t.Fatalf("Subscribe secret: %v", err)
				}
				fsc.expectCmd(t, "subscribe", "secret")
				return b
			}

			var b PubSuber
			if authFirst {
				reAuth()
				b = subscribeSecret()
			} else {
				b = subscribeSecret()
				reAuth()
			}
			if err := a.Ping(ctx, "after-auth"); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			fsc.expectCmd(t, "ping", "after-auth")

			// Replies in write order.
			if authFirst {
				fsc.write(t, "+OK\r\n")
				fsc.sendError(t, "NOPERM No permissions to access a channel")
			} else {
				fsc.sendError(t, "NOPERM No permissions to access a channel")
				fsc.write(t, "+OK\r\n")
			}
			fsc.sendMessage(t, "pong", "after-auth")

			if err := waitForError(t, b.Events()); !strings.Contains(err.Error(), "NOPERM") {
				t.Fatalf("subscriber got %v, want the NOPERM reply", err)
			}
			// The pong reaches a, and nothing before it is an error: the
			// NOPERM was not taken for a's (or anyone else's) reply.
			for {
				ev := recvEvent(t, a.Events())
				if err, ok := ev.(error); ok {
					t.Fatalf("bystander got error %v", err)
				}
				if pong, ok := ev.(*Pong); ok {
					if pong.Payload != "after-auth" {
						t.Fatalf("pong payload = %q, want %q (the AUTH +OK surfaced)", pong.Payload, "after-auth")
					}
					break
				}
			}
			// The AUTH +OK did not surface on the rejected subscriber
			// either.
			select {
			case ev := <-b.Events():
				t.Fatalf("unexpected event on the rejected subscriber: %#v", ev)
			case <-time.After(50 * time.Millisecond):
			}

			// An error reply leaves the connection healthy.
			expectNoDial(t, srv, 50*time.Millisecond)
			fsc.sendMessage(t, "message", "cha", "still-here")
			for {
				ev := recvEvent(t, a.Events())
				if msg, ok := ev.(*Message); ok {
					if msg.Payload != "still-here" {
						t.Fatalf("message = %q, want %q", msg.Payload, "still-here")
					}
					break
				}
			}
		})
	}
}

// A rejected in-place AUTH settles the AUTH's own ledger entry: a ping
// written after it still gets its own pong. This relies on the current
// behaviour that an error reply leaves the connection in place; if
// #4429 decides to retire the connection on a rejected AUTH, the
// replacement fails the in-flight ping and this test must change.
func TestReAuthErrorReplySettlesAuthEntry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"WRONGPASS", "WRONGPASS invalid username-password pair or user is disabled."},
		// A password-only AUTH when the default user has no password.
		{"ERR AUTH", "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv := newFakeServer()
			srv.autoConfirm = true
			var retire atomic.Pointer[pool.Conn]
			m := newReAuthTestManager(t, srv, true, &retire)

			h, err := m.Subscribe(ctx, "ch")
			if err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
			fsc := srv.waitDial(t)
			fsc.expectCmd(t, "subscribe", "ch")
			waitForConfirmation(t, h.Events(), "subscribe", "ch")

			if err := fsc.poolConn.GetPubSubReAuth()("user", "pass"); err != nil {
				t.Fatalf("re-auth: %v", err)
			}
			fsc.expectCmd(t, "auth", "user", "pass")
			if err := h.Ping(ctx, "after-auth"); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			fsc.expectCmd(t, "ping", "after-auth")

			fsc.sendError(t, tc.reply)
			fsc.sendMessage(t, "pong", "after-auth")

			// Had the error settled the ping's entry, the pong would find
			// no waiter and be dropped.
			expectPong(t, h.Events(), "after-auth")

			// Pinned until #4429 decides otherwise: no replacement was
			// dialed.
			expectNoDial(t, srv, 50*time.Millisecond)
		})
	}
}
