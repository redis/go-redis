package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

func newPipePubSub(t *testing.T, serverFn func(net.Conn)) *PubSub {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	go serverFn(serverConn)

	cn := pool.NewConn(clientConn)
	ps := &PubSub{
		opt: &Options{
			Addr:         "127.0.0.1:6379",
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
		},
		newConn: func(ctx context.Context, addr string, channels []string, onInit ...func(*pool.Conn)) (*pool.Conn, error) {
			return cn, nil
		},
		closeConn: func(c *pool.Conn) error {
			return c.Close()
		},
	}
	ps.init()
	return ps
}

func writePubSubMessage(conn net.Conn, ch, payload string) error {
	_, err := fmt.Fprintf(
		conn,
		"*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(ch), ch, len(payload), payload,
	)
	return err
}

func readPubSubTestCmd(rd *bufio.Reader) ([]string, error) {
	line, err := rd.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[0] != '*' {
		return nil, fmt.Errorf("unexpected RESP array header: %q", line)
	}
	var n int
	if _, err := fmt.Sscanf(line, "*%d", &n); err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := rd.ReadString('\n')
		if err != nil {
			return nil, err
		}
		var sz int
		if _, err := fmt.Sscanf(hdr, "$%d", &sz); err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(rd, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

// TestPubSubChannelCloseUnblocksWhenFull verifies that closing a PubSub
// immediately exits the Channel() goroutine and closes msgCh even when the
// buffer is full and no consumer is reading (rather than blocking for
// chanSendTimeout, default 1 minute).
func TestPubSubChannelCloseUnblocksWhenFull(t *testing.T) {
	msgReadByClient := make(chan struct{})
	ps := newPipePubSub(t, func(conn net.Conn) {
		defer conn.Close()
		rd := bufio.NewReader(conn)
		if _, err := readPubSubTestCmd(rd); err != nil {
			return
		}
		_, _ = conn.Write([]byte("*3\r\n$9\r\nsubscribe\r\n$4\r\nchan\r\n:1\r\n"))
		// Write msg-1 (unbuffered channel blocks initMsgChan on c.msgCh <- msg-1).
		_ = writePubSubMessage(conn, "chan", "msg-1")
		close(msgReadByClient)
		_, _ = rd.ReadByte()
	})

	if err := ps.Subscribe(context.Background(), "chan"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	ch := ps.Channel(
		WithChannelSize(0),
		WithChannelSendTimeout(time.Minute),
		WithChannelHealthCheckInterval(0),
	)

	select {
	case <-msgReadByClient:
	case <-time.After(2 * time.Second):
		t.Fatal("server write did not complete")
	}
	// Let initMsgChan park on `case c.msgCh <- msg:`.
	time.Sleep(20 * time.Millisecond)

	if err := ps.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Give initMsgChan a moment to react to <-c.pubSub.exit and close(c.msgCh).
	time.Sleep(20 * time.Millisecond)

	select {
	case msg, ok := <-ch:
		if ok {
			t.Fatalf("Channel() stayed blocked on send after PubSub.Close() and delivered %q instead of closing immediately", msg.Payload)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Channel() did not close after PubSub.Close()")
	}
}

// TestPubSubChannelWithSubscriptionsCloseUnblocksWhenFull mirrors
// TestPubSubChannelCloseUnblocksWhenFull for ChannelWithSubscriptions().
func TestPubSubChannelWithSubscriptionsCloseUnblocksWhenFull(t *testing.T) {
	subReadByClient := make(chan struct{})
	ps := newPipePubSub(t, func(conn net.Conn) {
		defer conn.Close()
		rd := bufio.NewReader(conn)
		if _, err := readPubSubTestCmd(rd); err != nil {
			return
		}
		_, _ = conn.Write([]byte("*3\r\n$9\r\nsubscribe\r\n$4\r\nchan\r\n:1\r\n"))
		close(subReadByClient)
		_, _ = rd.ReadByte()
	})

	if err := ps.Subscribe(context.Background(), "chan"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	ch := ps.ChannelWithSubscriptions(
		WithChannelSize(0),
		WithChannelSendTimeout(time.Minute),
		WithChannelHealthCheckInterval(0),
	)

	select {
	case <-subReadByClient:
	case <-time.After(2 * time.Second):
		t.Fatal("server write did not complete")
	}
	time.Sleep(20 * time.Millisecond)

	if err := ps.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	time.Sleep(20 * time.Millisecond)

	select {
	case msg, ok := <-ch:
		if ok {
			t.Fatalf("ChannelWithSubscriptions() stayed blocked on send after PubSub.Close() and delivered %#v instead of closing immediately", msg)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ChannelWithSubscriptions() did not close after PubSub.Close()")
	}
}

// TestPubSubHealthCheckExitsOnCloseWithoutReconnect verifies that when the
// health-check goroutine observes Close() (pool.ErrClosed from Ping), it exits
// cleanly without attempting to reconnect.
func TestPubSubHealthCheckExitsOnCloseWithoutReconnect(t *testing.T) {
	var newConnCalls int
	ps := &PubSub{
		opt: &Options{
			Addr:         "127.0.0.1:6379",
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
		},
		newConn: func(ctx context.Context, addr string, channels []string, onInit ...func(*pool.Conn)) (*pool.Conn, error) {
			newConnCalls++
			return nil, pool.ErrClosed
		},
		closeConn: func(c *pool.Conn) error { return nil },
	}
	ps.init()

	// Close before Channel() so Ping immediately observes pool.ErrClosed.
	if err := ps.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ch := ps.Channel(
		WithChannelSize(1),
		WithChannelHealthCheckInterval(5*time.Millisecond),
	)

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected closed channel after PubSub.Close()")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("channel did not close after PubSub.Close()")
	}
	if newConnCalls != 0 {
		t.Fatalf("newConn calls after Close = %d, want 0", newConnCalls)
	}
}
