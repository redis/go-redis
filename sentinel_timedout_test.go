package redis

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeRESP is a minimal RESP2 server. handle returns the reply for one command, or "" to
// send nothing (a server that stopped answering). silent makes every command go unanswered,
// as a Sentinel whose node died without closing its sockets.
type fakeRESP struct {
	ln     net.Listener
	silent atomic.Bool
	handle func(args []string) string
	mu     sync.Mutex
	conns  []net.Conn
}

func startFakeRESP(t *testing.T, handle func(args []string) string) *fakeRESP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeRESP{ln: ln, handle: handle}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns = append(f.conns, c)
			f.mu.Unlock()
			go f.serve(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); f.dropConns() })
	return f
}

func (f *fakeRESP) addr() string { return f.ln.Addr().String() }

func (f *fakeRESP) dropConns() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		_ = c.Close()
	}
	f.conns = nil
}

func (f *fakeRESP) serve(c net.Conn) {
	r := bufio.NewReader(c)
	for {
		args, err := readFakeRESPCommand(r)
		if err != nil {
			return
		}
		if f.silent.Load() {
			continue
		}
		if out := f.handle(args); out != "" {
			if _, err := c.Write([]byte(out)); err != nil {
				return
			}
		}
	}
}

func readFakeRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(line)[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		if _, err := r.ReadString('\n'); err != nil { // $len
			return nil, err
		}
		v, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		args = append(args, strings.TrimSuffix(v, "\r\n"))
	}
	return args, nil
}

func respBulkArray(vals ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(vals))
	for _, v := range vals {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(v), v)
	}
	return b.String()
}

// sentinelHandler answers as a Sentinel that knows master at masterAddr, or, when
// knowsMaster is false, as one that has no master for the name yet.
func sentinelHandler(masterAddr string, knowsMaster *atomic.Bool) func([]string) string {
	host, port, _ := net.SplitHostPort(masterAddr)
	return func(args []string) string {
		switch strings.ToLower(args[0]) {
		case "sentinel":
			switch strings.ToLower(args[1]) {
			case "get-master-addr-by-name":
				if !knowsMaster.Load() {
					return "*-1\r\n"
				}
				return respBulkArray(host, port)
			case "sentinels", "replicas", "slaves":
				return "*0\r\n"
			}
		case "subscribe":
			var b strings.Builder
			for i, ch := range args[1:] {
				fmt.Fprintf(&b, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, i+1)
			}
			return b.String()
		case "ping":
			return "+PONG\r\n"
		}
		return "-ERR unknown command\r\n"
	}
}

func masterHandler(args []string) string {
	switch strings.ToLower(args[0]) {
	case "ping":
		return "+PONG\r\n"
	case "role":
		return "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n"
	}
	return "-ERR unknown command\r\n"
}

// The cached Sentinel stops answering (its node died silently) while another
// Sentinel is healthy. With DialTimeout shorter than ReadTimeout, the lookup on the cached
// Sentinel uses up the dial deadline. Before the fix MasterAddr returned without dropping it,
// so every later dial asked the same dead Sentinel and the client never recovered.
func TestFailoverClientDropsTimedOutCachedSentinel(t *testing.T) {
	master := startFakeRESP(t, masterHandler)

	aKnows, bKnows := &atomic.Bool{}, &atomic.Bool{}
	aKnows.Store(true) // only A answers at first, so A becomes the cached Sentinel
	sentA := startFakeRESP(t, sentinelHandler(master.addr(), aKnows))
	sentB := startFakeRESP(t, sentinelHandler(master.addr(), bKnows))

	rdb := NewFailoverClient(&FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentA.addr(), sentB.addr()},
		DialTimeout:     300 * time.Millisecond,
		ReadTimeout:     3 * time.Second,
		WriteTimeout:    3 * time.Second,
		MaxRetries:      -1,
		PoolSize:        4,
		Protocol:        2,
		DisableIdentity: true,
	})
	defer rdb.Close()

	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("initial ping: %v", err)
	}

	// A goes silent, B learns the master, and the master drops every client connection,
	// so the next command has to dial and look the master up again.
	sentA.silent.Store(true)
	bKnows.Store(true)
	master.dropConns()

	// Without ContextTimeoutEnabled a read on the silent Sentinel runs to ReadTimeout, whatever
	// the dial deadline: once on the cached Sentinel, and once more in the sweep, which waits for
	// every Sentinel it asked. So 2 x ReadTimeout is the expected worst case here.
	const window, bound = 20 * time.Second, 7 * time.Second
	deadline := time.Now().Add(window)
	start := time.Now()
	var lastErr error
	for time.Now().Before(deadline) {
		lastErr = rdb.Ping(ctx).Err()
		if lastErr == nil {
			took := time.Since(start)
			t.Logf("recovered after %s", took.Round(time.Millisecond))
			if took > bound {
				t.Fatalf("recovered, but took %s; want under %s", took, bound)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("never recovered in %s while Sentinel B was healthy; last error: %v", window, lastErr)
}
