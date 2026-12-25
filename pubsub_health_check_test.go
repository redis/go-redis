package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPubSubChannelReconnectsWhenPingsAreUnanswered(t *testing.T) {
	const note = "after-reconnect"
	srv := startFakePubSubServer(t,
		func(connID int32) bool { return connID > 1 },
		func(connID int32, conn net.Conn, channel string, subCount int) {
			if connID > 1 && subCount == 1 {
				_ = fakePubSubWriteArray(conn, "message", channel, note)
			}
		},
	)

	client := NewClient(&Options{
		Addr:            srv.ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })

	ps := client.Subscribe(context.Background(), "news")
	t.Cleanup(func() { _ = ps.Close() })
	ch := ps.Channel(func(c *channel) {
		c.checkInterval = 10 * time.Millisecond
		c.healthCheckTimeout = 150 * time.Millisecond
		c.pingTimeout = time.Second
		c.reconnectTimeout = time.Second
	})

	// The accept loop counts connections before serveConn parses SUBSCRIBE,
	// so wait for the resubscription itself rather than just the socket.
	waitForFakePubSub(t, 3*time.Second, func() bool {
		return srv.conns.Load() >= 2 && srv.subscribes.Load() >= 2
	})
	if got := srv.pings.Load(); got < 1 {
		t.Fatalf("pings sent on silent connection = %d, want >= 1", got)
	}
	if got := srv.subscribes.Load(); got < 2 {
		t.Fatalf("subscribe commands = %d, want >= 2", got)
	}

	select {
	case msg, ok := <-ch:
		if !ok {
			t.Fatal("channel closed after reconnect")
		}
		if msg.Payload != note {
			t.Fatalf("message payload = %q, want %q", msg.Payload, note)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a message on the resubscribed connection")
	}

	// The replacement connection answers PINGs, so it must stay in use.
	time.Sleep(300 * time.Millisecond)
	if got := srv.conns.Load(); got != 2 {
		t.Fatalf("connections = %d, want 2 after recovery", got)
	}
}

func TestPubSubChannelKeepsConnectionWhenPingsAreAnswered(t *testing.T) {
	srv := startFakePubSubServer(t, func(int32) bool { return true }, nil)

	client := NewClient(&Options{
		Addr:            srv.ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })

	ps := client.Subscribe(context.Background(), "news")
	t.Cleanup(func() { _ = ps.Close() })
	_ = ps.Channel(func(c *channel) {
		c.checkInterval = 10 * time.Millisecond
		c.healthCheckTimeout = 100 * time.Millisecond
		c.pingTimeout = time.Second
		c.reconnectTimeout = time.Second
	})

	waitForFakePubSub(t, 2*time.Second, func() bool { return srv.pings.Load() > 0 })
	time.Sleep(250 * time.Millisecond)

	if got := srv.conns.Load(); got != 1 {
		t.Fatalf("connections = %d, want 1 for a connection answering pings", got)
	}
	if got := srv.subscribes.Load(); got != 1 {
		t.Fatalf("subscribe commands = %d, want 1", got)
	}
}

func TestPubSubChannelLongCheckIntervalDoesNotReconnect(t *testing.T) {
	srv := startFakePubSubServer(t, func(int32) bool { return true }, nil)

	client := NewClient(&Options{
		Addr:            srv.ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })

	ps := client.Subscribe(context.Background(), "news")
	t.Cleanup(func() { _ = ps.Close() })
	_ = ps.Channel(func(c *channel) {
		// A check interval longer than the health check timeout must not
		// turn the first probe into an immediate reconnect.
		c.checkInterval = 200 * time.Millisecond
		c.healthCheckTimeout = 80 * time.Millisecond
		c.pingTimeout = time.Second
		c.reconnectTimeout = time.Second
	})

	waitForFakePubSub(t, 2*time.Second, func() bool { return srv.pings.Load() >= 2 })
	time.Sleep(150 * time.Millisecond)

	if got := srv.conns.Load(); got != 1 {
		t.Fatalf("connections = %d, want 1 for a connection answering pings", got)
	}
	if got := srv.subscribes.Load(); got != 1 {
		t.Fatalf("subscribe commands = %d, want 1", got)
	}
}

func TestPubSubChannelPermissionErrorRepliesKeepConnection(t *testing.T) {
	srv := startFakePubSubServer(t, func(int32) bool { return true }, nil)
	srv.rejectPings = func(int32) bool { return true }

	client := NewClient(&Options{
		Addr:            srv.ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })

	ps := client.Subscribe(context.Background(), "news")
	t.Cleanup(func() { _ = ps.Close() })
	_ = ps.Channel(func(c *channel) {
		c.checkInterval = 20 * time.Millisecond
		// The receive loop backs off 100ms between Redis error replies,
		// so keep the health window well above that backoff.
		c.healthCheckTimeout = 500 * time.Millisecond
		c.pingTimeout = time.Second
		c.reconnectTimeout = time.Second
	})

	waitForFakePubSub(t, 2*time.Second, func() bool { return srv.pings.Load() >= 2 })
	time.Sleep(900 * time.Millisecond)

	// NOPERM for PING is still a response from a healthy server.
	if got := srv.conns.Load(); got != 1 {
		t.Fatalf("connections = %d, want 1 when ping is rejected with an error reply", got)
	}
	if got := srv.subscribes.Load(); got != 1 {
		t.Fatalf("subscribe commands = %d, want 1", got)
	}
}

func TestPubSubChannelSlowConsumerDoesNotTriggerHealthReconnect(t *testing.T) {
	for _, useAll := range []bool{false, true} {
		name := "Channel"
		if useAll {
			name = "ChannelWithSubscriptions"
		}
		t.Run(name, func(t *testing.T) {
			srv := startFakePubSubServer(t,
				func(int32) bool { return true },
				func(_ int32, conn net.Conn, channel string, subCount int) {
					if subCount == 1 {
						_ = fakePubSubWriteArray(conn, "message", channel, "m1")
						_ = fakePubSubWriteArray(conn, "message", channel, "m2")
					}
				},
			)

			client := NewClient(&Options{
				Addr:            srv.ln.Addr().String(),
				Protocol:        2,
				DisableIdentity: true,
			})
			t.Cleanup(func() { _ = client.Close() })

			ps := client.Subscribe(context.Background(), "news")
			t.Cleanup(func() { _ = ps.Close() })

			opts := func(c *channel) {
				c.chanSize = 1
				c.chanSendTimeout = 2 * time.Second
				c.checkInterval = 15 * time.Millisecond
				c.healthCheckTimeout = 120 * time.Millisecond
				c.pingTimeout = time.Second
				c.reconnectTimeout = time.Second
			}
			var ch <-chan *Message
			var allCh <-chan interface{}
			if useAll {
				allCh = ps.ChannelWithSubscriptions(opts)
			} else {
				ch = ps.Channel(opts)
			}

			waitForFakePubSub(t, 2*time.Second, func() bool { return srv.pings.Load() > 0 })
			// Keep the Go channel full for longer than healthCheckTimeout
			// without consuming anything. The receiver is blocked on the
			// consumer, not on Redis, so the connection must be kept.
			time.Sleep(350 * time.Millisecond)
			if got := srv.conns.Load(); got != 1 {
				t.Fatalf("connections = %d, want 1 while the consumer is slow", got)
			}
			if got := srv.subscribes.Load(); got != 1 {
				t.Fatalf("subscribe commands = %d, want 1", got)
			}

			if useAll {
				var got []string
				for len(got) < 2 {
					select {
					case item, ok := <-allCh:
						if !ok {
							t.Fatalf("channel closed after %d messages", len(got))
						}
						switch item := item.(type) {
						case *Subscription:
						case *Message:
							got = append(got, item.Payload)
						}
					case <-time.After(2 * time.Second):
						t.Fatalf("timed out after %d messages", len(got))
					}
				}
				if got[0] != "m1" || got[1] != "m2" {
					t.Fatalf("messages = %v, want [m1 m2]", got)
				}
			} else {
				for want := range []string{"m1", "m2"} {
					select {
					case msg, ok := <-ch:
						if !ok {
							t.Fatalf("channel closed before message %d", want+1)
						}
						wantPayload := "m1"
						if want == 1 {
							wantPayload = "m2"
						}
						if msg.Payload != wantPayload {
							t.Fatalf("message %d payload = %q, want %q", want+1, msg.Payload, wantPayload)
						}
					case <-time.After(2 * time.Second):
						t.Fatalf("timed out waiting for message %d", want+1)
					}
				}
			}
		})
	}
}

type fakePubSubServer struct {
	ln         net.Listener
	conns      atomic.Int32
	pings      atomic.Int32
	subscribes atomic.Int32

	answerPings func(connID int32) bool
	rejectPings func(connID int32) bool
	onSubscribe func(connID int32, conn net.Conn, channel string, subCount int)

	mu     sync.Mutex
	active map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func startFakePubSubServer(
	t *testing.T,
	answerPings func(connID int32) bool,
	onSubscribe func(connID int32, conn net.Conn, channel string, subCount int),
) *fakePubSubServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fakePubSubServer{
		ln:          ln,
		answerPings: answerPings,
		onSubscribe: onSubscribe,
		active:      make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			connID := s.conns.Add(1)
			s.mu.Lock()
			s.active[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer func() {
					s.mu.Lock()
					delete(s.active, conn)
					s.mu.Unlock()
					_ = conn.Close()
				}()
				s.serveConn(connID, conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		s.mu.Lock()
		for conn := range s.active {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *fakePubSubServer) serveConn(connID int32, conn net.Conn) {
	rd := bufio.NewReader(conn)
	subCount := 0
	for {
		args, err := fakePubSubReadCommand(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToLower(args[0]) {
		case "subscribe", "psubscribe", "ssubscribe":
			kind := strings.ToLower(args[0])
			for _, channel := range args[1:] {
				subCount++
				s.subscribes.Add(1)
				if _, err := fmt.Fprintf(conn, "*3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n",
					len(kind), kind, len(channel), channel, subCount); err != nil {
					return
				}
				if s.onSubscribe != nil {
					s.onSubscribe(connID, conn, channel, subCount)
				}
			}
		case "unsubscribe", "punsubscribe", "sunsubscribe":
			kind := strings.ToLower(args[0])
			for _, channel := range args[1:] {
				if subCount > 0 {
					subCount--
				}
				if _, err := fmt.Fprintf(conn, "*3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n",
					len(kind), kind, len(channel), channel, subCount); err != nil {
					return
				}
			}
		case "ping":
			s.pings.Add(1)
			if s.rejectPings != nil && s.rejectPings(connID) {
				if _, err := io.WriteString(conn, "-NOPERM this user has no permissions to run the 'ping' command\r\n"); err != nil {
					return
				}
				continue
			}
			if s.answerPings == nil || s.answerPings(connID) {
				payload := ""
				if len(args) > 1 {
					payload = args[1]
				}
				if err := fakePubSubWriteArray(conn, "pong", payload); err != nil {
					return
				}
			}
		case "hello":
			// Make the client fall back to RESP2, which is what this fake
			// server speaks for PubSub traffic.
			if _, err := io.WriteString(conn, "-ERR unknown command 'hello'\r\n"); err != nil {
				return
			}
		case "quit":
			return
		default:
			if _, err := io.WriteString(conn, "+OK\r\n"); err != nil {
				return
			}
		}
	}
}

func fakePubSubReadCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("unexpected RESP command line %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid RESP array length %q", line)
	}
	args := make([]string, n)
	for i := range n {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimSuffix(line, "\r\n")
		if len(line) == 0 || line[0] != '$' {
			return nil, fmt.Errorf("unexpected RESP bulk length %q", line)
		}
		size, err := strconv.Atoi(line[1:])
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid RESP bulk length %q", line)
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:size])
	}
	return args, nil
}

func fakePubSubWriteArray(w io.Writer, args ...string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func waitForFakePubSub(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before timeout")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
