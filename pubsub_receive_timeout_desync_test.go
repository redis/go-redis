package redis_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// timeoutServer is a minimal Pub/Sub fake server that reproduces a receive
// timeout firing in the middle of a message (issue #1702). It speaks RESP2 or
// RESP3.
//
// On the first connection it writes the first message followed by the head of a
// second frame whose bulk header announces more bytes than are sent, so the
// client reads the first message and then blocks in the middle of the second
// frame until the receive timeout fires. The tail is never sent, so the cut is
// deterministic: there is no way for the second frame to arrive whole.
//
// A connection left mid-frame is never retired, so the subscription stops
// forever. A connection that is correctly retired reconnects, and the server
// delivers a "recovered" message on the second connection, which a healthy
// client receives.
type timeoutServer struct {
	ln    net.Listener
	resp3 bool
	// midPush makes the cut frame an unrelated RESP3 invalidate push instead of
	// the pub/sub message, so the timeout fires inside push-notification
	// processing rather than inside the reply read.
	midPush bool

	conns atomic.Int32
}

func startTimeoutServer(t *testing.T, resp3, midPush bool) *timeoutServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &timeoutServer{ln: ln, resp3: resp3, midPush: midPush}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	return s
}

// readRESP reads one RESP array of bulk strings (a client command).
func readRESP(rd *bufio.Reader) ([]string, error) {
	line, err := rd.ReadString('\n')
	if err != nil {
		return nil, err
	}
	var n int
	if _, err := fmt.Sscanf(line, "*%d", &n); err != nil {
		return nil, fmt.Errorf("bad array header %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		head, err := rd.ReadString('\n')
		if err != nil {
			return nil, err
		}
		var l int
		if _, err := fmt.Sscanf(head, "$%d", &l); err != nil {
			return nil, fmt.Errorf("bad bulk header %q", head)
		}
		buf := make([]byte, l+2)
		for off := 0; off < len(buf); {
			m, err := rd.Read(buf[off:])
			if err != nil {
				return nil, err
			}
			off += m
		}
		args = append(args, string(buf[:l]))
	}
	return args, nil
}

// message builds a complete pub/sub message frame for the negotiated protocol.
func (s *timeoutServer) message(payload string) string {
	head := "*3"
	if s.resp3 {
		head = ">3"
	}
	return fmt.Sprintf("%s\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$%d\r\n%s\r\n", head, len(payload), payload)
}

func (s *timeoutServer) subAck() string {
	head := "*3"
	if s.resp3 {
		head = ">3"
	}
	return head + "\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
}

// cutFrame returns the head of a frame whose bulk body is announced as 15 bytes
// but only partly sent, so a reader blocks in the middle of it.
func (s *timeoutServer) cutFrame() string {
	if s.midPush {
		return ">2\r\n$10\r\ninvalidate\r\n$15\r\nabc"
	}
	head := "*3"
	if s.resp3 {
		head = ">3"
	}
	return head + "\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$15\r\nabc"
}

func (s *timeoutServer) serve(c net.Conn) {
	defer c.Close()
	n := s.conns.Add(1)
	rd := bufio.NewReader(c)
	for {
		args, err := readRESP(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToLower(args[0]) {
		case "hello":
			if s.resp3 {
				_, _ = c.Write([]byte("%0\r\n")) // empty RESP3 map: HELLO 3 accepted
			} else {
				_, _ = c.Write([]byte("-ERR unknown command\r\n"))
			}
		case "client", "auth":
			_, _ = c.Write([]byte("-ERR unknown command\r\n"))
		case "subscribe":
			_, _ = c.Write([]byte(s.subAck()))
			if n == 1 {
				// First message, then a frame cut in the middle (never
				// completed). The first message and the cut head go in one
				// write, so the head is buffered with no further socket read.
				_, _ = c.Write([]byte(s.message("first") + s.cutFrame()))
			} else {
				// Reconnect: deliver a clean message a healthy client receives.
				_, _ = c.Write([]byte(s.message("recovered")))
			}
		}
	}
}

func newTimeoutClient(s *timeoutServer) *redis.Client {
	proto := 2
	if s.resp3 {
		proto = 3
	}
	return redis.NewClient(&redis.Options{
		Addr:            s.ln.Addr().String(),
		Protocol:        proto,
		DisableIdentity: true,
	})
}

// TestPubSubReceiveTimeoutMidMessage checks that a ReceiveTimeout firing in the
// middle of a frame does not leave the subscription stuck: the connection is
// retired, PubSub reconnects and resubscribes, and a message published after
// the reconnect is delivered. A connection left mid-frame would instead keep
// reading leftover bytes as fresh replies and never recover (issue #1702).
//
// The cut frame's head is buffered together with the first message, so
// cn.BytesRead() (socket bytes) does not advance while the reply read moves
// through the buffer; the fix must look at the reader's position, not the
// socket counter alone. The midPush case puts the cut inside an unrelated RESP3
// push, so the timeout fires during push-notification processing.
func TestPubSubReceiveTimeoutMidMessage(t *testing.T) {
	cases := []struct {
		name    string
		resp3   bool
		midPush bool
	}{
		{"resp2", false, false},
		{"resp3", true, false},
		{"resp3/mid-push", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := startTimeoutServer(t, tc.resp3, tc.midPush)
			rdb := newTimeoutClient(s)
			defer rdb.Close()

			ctx := context.Background()
			ps := rdb.Subscribe(ctx, "news")
			defer ps.Close()

			deadline := time.Now().Add(5 * time.Second)
			var gotFirst, gotRecovered bool
			for time.Now().Before(deadline) && !gotRecovered {
				msg, err := ps.ReceiveTimeout(ctx, 40*time.Millisecond)
				if err != nil {
					continue
				}
				switch m := msg.(type) {
				case *redis.Pong:
					t.Fatalf("got Pong %q: leftover bytes were parsed as a reply (connection desynced)", m.Payload)
				case *redis.Message:
					switch m.Payload {
					case "first":
						gotFirst = true
					case "recovered":
						gotRecovered = true
					default:
						t.Fatalf("unexpected message payload %q (connection desynced)", m.Payload)
					}
				}
			}
			if !gotFirst {
				t.Fatalf("first message never delivered")
			}
			if !gotRecovered {
				t.Fatalf("subscription did not recover after the mid-frame timeout: "+
					"the connection was not retired (opened %d)", s.conns.Load())
			}
		})
	}
}

// quietServer answers the handshake and SUBSCRIBE, optionally delivers one
// complete unrelated push, then stays silent so every later ReceiveTimeout
// fires on a frame boundary.
type quietServer struct {
	ln    net.Listener
	resp3 bool
	// pushThenSilence sends one complete RESP3 push (not a pub/sub message)
	// right after SUBSCRIBE, then nothing.
	pushThenSilence bool
	conns           atomic.Int32
}

func startQuietServer(t *testing.T, resp3, pushThenSilence bool) *quietServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &quietServer{ln: ln, resp3: resp3, pushThenSilence: pushThenSilence}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.conns.Add(1)
			go s.serve(c)
		}
	}()
	return s
}

func (s *quietServer) serve(c net.Conn) {
	defer c.Close()
	rd := bufio.NewReader(c)
	ack := "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
	if s.resp3 {
		ack = ">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
	}
	for {
		args, err := readRESP(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToLower(args[0]) {
		case "hello":
			if s.resp3 {
				_, _ = c.Write([]byte("%0\r\n"))
			} else {
				_, _ = c.Write([]byte("-ERR unknown command\r\n"))
			}
		case "subscribe":
			_, _ = c.Write([]byte(ack))
			if s.pushThenSilence {
				// One complete, unrelated push the client drains before the
				// reply read, then silence. The drain lands on a frame
				// boundary, so the following receive timeouts must keep the
				// connection.
				_, _ = c.Write([]byte(">2\r\n$10\r\ninvalidate\r\n$3\r\nkey\r\n"))
			}
		default:
			_, _ = c.Write([]byte("-ERR unknown command\r\n"))
		}
	}
}

// TestPubSubReceiveTimeoutCleanBoundaryKeepsConn guards the other direction: a
// receive timeout that leaves the reader on a frame boundary must keep the
// connection, not reconnect on every poll.
func TestPubSubReceiveTimeoutCleanBoundaryKeepsConn(t *testing.T) {
	cases := []struct {
		name            string
		resp3           bool
		pushThenSilence bool
	}{
		{"resp2/idle", false, false},
		{"resp3/idle", true, false},
		{"resp3/push-then-silence", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := startQuietServer(t, tc.resp3, tc.pushThenSilence)
			proto := 2
			if tc.resp3 {
				proto = 3
			}
			rdb := redis.NewClient(&redis.Options{
				Addr:            s.ln.Addr().String(),
				Protocol:        proto,
				DisableIdentity: true,
			})
			defer rdb.Close()

			ctx := context.Background()
			ps := rdb.Subscribe(ctx, "news")
			defer ps.Close()

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 8; i++ {
					msg, _ := ps.ReceiveTimeout(ctx, 30*time.Millisecond)
					if _, ok := msg.(*redis.Message); ok {
						t.Errorf("unexpected data message on a silent server")
						return
					}
				}
			}()
			wg.Wait()

			if got := s.conns.Load(); got != 1 {
				t.Fatalf("clean receive timeouts reconnected: opened %d connections, want 1", got)
			}
		})
	}
}
