package redis

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// authPendingPubSub returns a RESP3 PubSub on one end of a net.Pipe that has
// sent an in-place AUTH (a credential rotation) whose reply is not read yet,
// so authPending is 1. The other end is returned as the fake server; what
// the client writes to it is discarded. dials reports how many connections
// the PubSub dialed: a second dial means it reconnected.
func authPendingPubSub(t *testing.T) (ps *PubSub, cn *pool.Conn, server net.Conn, dials func() int) {
	t.Helper()

	server, client := net.Pipe()
	t.Cleanup(func() { _ = server.Close() })
	cn = pool.NewConn(client)
	cn.SetResp3(true)
	go func() { _, _ = io.Copy(io.Discard, server) }()

	var mu sync.Mutex
	n := 0
	ps = &PubSub{
		opt: &Options{Addr: "stub:6379", Protocol: 3, WriteTimeout: time.Second},
		newConn: func(_ context.Context, _ string, _ []string, onInit ...func(*pool.Conn)) (*pool.Conn, error) {
			mu.Lock()
			n++
			first := n == 1
			mu.Unlock()
			if !first {
				return nil, io.EOF
			}
			for _, fn := range onInit {
				fn(cn)
			}
			return cn, nil
		},
		closeConn: func(cn *pool.Conn) error { return cn.Close() },
	}
	ps.init()
	t.Cleanup(func() { _ = ps.Close() })

	ps.mu.Lock()
	_, err := ps.conn(context.Background(), nil)
	ps.mu.Unlock()
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	reAuth := cn.GetPubSubReAuth()
	if reAuth == nil {
		t.Fatal("connection has no re-auth callback")
	}
	if err := reAuth("user", "pass"); err != nil {
		t.Fatalf("re-auth: %v", err)
	}
	if got := pubSubAuthPending(ps); got != 1 {
		t.Fatalf("authPending after re-auth = %d, want 1", got)
	}

	dials = func() int {
		mu.Lock()
		defer mu.Unlock()
		return n
	}
	return ps, cn, server, dials
}

func pubSubAuthPending(ps *PubSub) int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.authPending == nil {
		return 0
	}
	return int(max(0, ps.authPending.count.Load()))
}

// writeFrames writes the given RESP frames to the fake server end in the
// background (net.Pipe writes block until the client reads them).
func writeFrames(server net.Conn, frames ...string) {
	go func() {
		for _, f := range frames {
			if _, err := server.Write([]byte(f)); err != nil {
				return
			}
		}
	}()
}

// While an in-place AUTH reply is pending, an error reply to another
// command (here a SUBSCRIBE rejected with NOPERM) must not be taken for a
// failed AUTH: the error goes to the caller, the connection is kept, and
// the AUTH reply that follows is still consumed.
// See https://github.com/redis/go-redis/issues/4302.
func TestPubSubReAuthIgnoresUnrelatedErrorReply(t *testing.T) {
	ps, cn, server, dials := authPendingPubSub(t)

	// The SUBSCRIBE was written before the AUTH, so its error comes first.
	writeFrames(server,
		"-NOPERM User user has no permissions to access the 'secret' channel\r\n",
		"+OK\r\n",
		">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nm1\r\n",
	)

	ctx := context.Background()
	_, err := ps.ReceiveTimeout(ctx, time.Second)
	if !IsPermissionError(err) {
		t.Fatalf("first ReceiveTimeout err = %v, want the NOPERM reply", err)
	}

	ps.mu.Lock()
	sameConn := ps.cn == cn
	ps.mu.Unlock()
	if !sameConn || dials() != 1 {
		t.Fatalf("NOPERM reply triggered a reconnect (same conn = %v, dials = %d)", sameConn, dials())
	}
	if got := pubSubAuthPending(ps); got != 1 {
		t.Fatalf("authPending after NOPERM = %d, want 1 (the AUTH reply is not read yet)", got)
	}

	// The +OK is consumed as the AUTH reply; the message is delivered.
	msg, err := ps.ReceiveTimeout(ctx, time.Second)
	if err != nil {
		t.Fatalf("second ReceiveTimeout: %v", err)
	}
	if m, ok := msg.(*Message); !ok || m.Channel != "ch" || m.Payload != "m1" {
		t.Fatalf("second ReceiveTimeout = %#v, want message m1 on ch", msg)
	}
	if got := pubSubAuthPending(ps); got != 0 {
		t.Fatalf("authPending after AUTH reply = %d, want 0", got)
	}
}

// A rejected in-place AUTH must still replace the connection: the
// connection keeps the old credentials otherwise, and authPending must not
// stay set for a reply that was already read.
func TestPubSubReAuthReconnectsOnAuthErrorReply(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"WRONGPASS", "WRONGPASS invalid username-password pair or user is disabled."},
		// A password-only AUTH when the default user has no password.
		{"ERR AUTH", "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps, cn, server, dials := authPendingPubSub(t)

			writeFrames(server, "-"+tc.reply+"\r\n")

			_, err := ps.ReceiveTimeout(context.Background(), time.Second)
			if err == nil || err.Error() != tc.reply {
				t.Fatalf("ReceiveTimeout err = %v, want %q", err, tc.reply)
			}

			ps.mu.Lock()
			sameConn := ps.cn == cn
			ps.mu.Unlock()
			if sameConn || dials() != 2 {
				t.Fatalf("AUTH error reply did not reconnect (same conn = %v, dials = %d)", sameConn, dials())
			}
			if !cn.IsClosed() {
				t.Fatal("rejected connection was not closed")
			}
			if got := pubSubAuthPending(ps); got != 0 {
				t.Fatalf("authPending after AUTH error = %d, want 0", got)
			}
		})
	}
}
