package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockingCancelTestServer is a minimal scripted RESP server for testing pure
// context cancellation on blocking commands without an external Redis instance.
type blockingCancelTestServer struct {
	ln    net.Listener
	resp3 bool

	mu    sync.Mutex
	conns map[net.Conn]struct{}

	dials           atomic.Int32
	blockingCmds    atomic.Int32
	onCommand       func(cmd []string, c net.Conn) (reply string, handled bool)
	blockingWaitCh  chan struct{}
	blockingRecvCh  chan string
	blockingReply   string
	blockingDelay   time.Duration
	nonBlockingWait time.Duration
}

func startBlockingCancelTestServer(t *testing.T, s *blockingCancelTestServer) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.ln = ln
	s.conns = make(map[net.Conn]struct{})
	t.Cleanup(func() {
		s.closeAll()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.dials.Add(1)
			s.mu.Lock()
			s.conns[c] = struct{}{}
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	return ln.Addr().String()
}

func (s *blockingCancelTestServer) closeAll() {
	if s.ln != nil {
		_ = s.ln.Close()
	}
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
	s.mu.Unlock()
}

func (s *blockingCancelTestServer) serve(c net.Conn) {
	defer func() {
		_ = c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	rd := bufio.NewReader(c)
	for {
		args, err := readRESPCommand(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		if s.onCommand != nil {
			if reply, handled := s.onCommand(args, c); handled {
				if reply != "" {
					if _, err := c.Write([]byte(reply)); err != nil {
						return
					}
				}
				continue
			}
		}
		name := strings.ToUpper(args[0])
		var reply string
		switch name {
		case "HELLO":
			if !s.resp3 {
				reply = "-ERR unknown command 'hello'\r\n"
			} else {
				reply = "%1\r\n+proto\r\n:3\r\n"
			}
		case "CLIENT":
			reply = "-ERR unknown subcommand\r\n"
		case "PING":
			reply = "+PONG\r\n"
		case "GET":
			if s.nonBlockingWait > 0 {
				time.Sleep(s.nonBlockingWait)
			}
			key := args[1]
			reply = fmt.Sprintf("$%d\r\n%s\r\n", len(key), key)
		case "BLPOP", "BRPOP", "BLMOVE", "BZPOPMIN", "XREAD", "WAIT":
			s.blockingCmds.Add(1)
			if s.blockingRecvCh != nil {
				select {
				case s.blockingRecvCh <- name:
				default:
				}
			}
			if s.blockingWaitCh != nil {
				<-s.blockingWaitCh
			}
			if s.blockingDelay > 0 {
				time.Sleep(s.blockingDelay)
			}
			if s.blockingReply != "" {
				reply = s.blockingReply
			} else {
				reply = "*2\r\n$1\r\nk\r\n$1\r\nv\r\n"
			}
		default:
			reply = "+OK\r\n"
		}
		if _, err := c.Write([]byte(reply)); err != nil {
			return
		}
	}
}

func newBlockingCancelClient(addr string, protocol int, ctxTimeout bool) *Client {
	return NewClient(&Options{
		Addr:                  addr,
		Protocol:              protocol,
		DisableIdentity:       true,
		PoolSize:              1,
		MaxRetries:            3,
		MinRetryBackoff:       5 * time.Millisecond,
		MaxRetryBackoff:       10 * time.Millisecond,
		ReadTimeout:           5 * time.Second,
		WriteTimeout:          2 * time.Second,
		ContextTimeoutEnabled: ctxTimeout,
	})
}

func awaitErr(t *testing.T, timeout time.Duration, fn func() error, onTimeout func()) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		if onTimeout != nil {
			onTimeout()
		}
		<-done
		t.Fatalf("command did not return within %v after context cancellation", timeout)
		return nil
	}
}

func TestBlockingCommandPureCancelTimeoutZero(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", protocol), func(t *testing.T) {
			unblock := make(chan struct{})
			defer close(unblock)

			srv := &blockingCancelTestServer{
				resp3:          protocol == 3,
				blockingWaitCh: unblock,
				blockingRecvCh: make(chan string, 4),
			}
			addr := startBlockingCancelTestServer(t, srv)

			rdb := newBlockingCancelClient(addr, protocol, true)
			defer rdb.Close()

			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("warmup PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 1 {
				t.Fatalf("dials after warmup = %d, want 1", got)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			err := awaitErr(t, time.Second, func() error {
				go func() {
					<-srv.blockingRecvCh
					cancel()
				}()
				return rdb.BLPop(ctx, 0, "k").Err()
			}, func() {
				srv.closeAll()
			})
			if err != context.Canceled {
				t.Fatalf("BLPop(0) err = %v (%T), want context.Canceled", err, err)
			}
			if got := srv.blockingCmds.Load(); got != 1 {
				t.Fatalf("blocking commands sent = %d, want 1 (must not retry after write)", got)
			}

			// Connection must have been removed from the pool and not reused.
			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("follow-up PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 2 {
				t.Fatalf("dials after cancel + PING = %d, want 2 (cancelled conn must not be reused)", got)
			}
		})
	}
}

func TestBlockingCommandPureCancelTimeoutPositive(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	srv := &blockingCancelTestServer{
		blockingWaitCh: unblock,
		blockingRecvCh: make(chan string, 4),
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	start := time.Now()
	err := awaitErr(t, time.Second, func() error {
		go func() {
			<-srv.blockingRecvCh
			cancel()
		}()
		// 5s server timeout -> cmdTimeout is 15s; cancel must interrupt promptly.
		return rdb.BLPop(ctx, 5*time.Second, "k").Err()
	}, func() {
		srv.closeAll()
	})
	if err != context.Canceled {
		t.Fatalf("BLPop(5s) err = %v (%T), want context.Canceled", err, err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("BLPop(5s) took %v to cancel, want prompt return", elapsed)
	}
	if got := srv.blockingCmds.Load(); got != 1 {
		t.Fatalf("blocking commands sent = %d, want 1 (must not retry after write)", got)
	}

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("follow-up PING failed: %v", err)
	}
	if got := srv.dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2 (cancelled conn must be removed)", got)
	}
}

func TestBlockingCommandPureCancelVariants(t *testing.T) {
	cases := []struct {
		name string
		run  func(ctx context.Context, rdb *Client) error
	}{
		{
			name: "BLMove_0",
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.BLMove(ctx, "src", "dst", "LEFT", "RIGHT", 0).Err()
			},
		},
		{
			name: "BZPopMin_5s",
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.BZPopMin(ctx, 5*time.Second, "z").Err()
			},
		},
		{
			name: "XRead_Block0",
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.XRead(ctx, &XReadArgs{Streams: []string{"s", "$"}, Block: 0}).Err()
			},
		},
		{
			name: "Wait_5s",
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.Wait(ctx, 1, 5*time.Second).Err()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unblock := make(chan struct{})
			defer close(unblock)

			srv := &blockingCancelTestServer{
				blockingWaitCh: unblock,
				blockingRecvCh: make(chan string, 4),
			}
			addr := startBlockingCancelTestServer(t, srv)

			rdb := newBlockingCancelClient(addr, 2, true)
			defer rdb.Close()

			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("warmup PING failed: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			err := awaitErr(t, time.Second, func() error {
				go func() {
					<-srv.blockingRecvCh
					cancel()
				}()
				return tc.run(ctx, rdb)
			}, func() {
				srv.closeAll()
			})
			if err != context.Canceled {
				t.Fatalf("%s err = %v (%T), want context.Canceled", tc.name, err, err)
			}
			if got := srv.blockingCmds.Load(); got != 1 {
				t.Fatalf("%s sent %d times, want 1", tc.name, got)
			}
			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("follow-up PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 2 {
				t.Fatalf("dials = %d, want 2", got)
			}
		})
	}
}

func TestBlockingCommandEarlyCancelWithDeadlineContext(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	srv := &blockingCancelTestServer{
		blockingWaitCh: unblock,
		blockingRecvCh: make(chan string, 4),
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := awaitErr(t, time.Second, func() error {
		go func() {
			<-srv.blockingRecvCh
			cancel()
		}()
		return rdb.BLPop(ctx, 0, "k").Err()
	}, func() {
		srv.closeAll()
	})
	if err != context.Canceled {
		t.Fatalf("early cancel on deadline ctx returned %v, want context.Canceled", err)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("follow-up PING failed: %v", err)
	}
	if got := srv.dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2", got)
	}
}

// cancelAfterReadConn intercepts the next Read that returns reply bytes, fires
// cancel(), and waits until the AfterFunc callback sets an expired read deadline
// on the socket before returning those reply bytes to proto.Reader. This
// deterministically exercises the stop() == false race with a completed reply.
type cancelAfterReadConn struct {
	net.Conn

	mu              sync.Mutex
	armed           bool
	cancel          context.CancelFunc
	deadlineApplied chan struct{}
	closed          bool
	pastDeadlineSet atomic.Bool
}

func (c *cancelAfterReadConn) arm(cancel context.CancelFunc) {
	c.mu.Lock()
	c.armed = true
	c.cancel = cancel
	c.deadlineApplied = make(chan struct{})
	c.closed = false
	c.mu.Unlock()
	c.pastDeadlineSet.Store(false)
}

func (c *cancelAfterReadConn) SetReadDeadline(t time.Time) error {
	err := c.Conn.SetReadDeadline(t)
	if !t.IsZero() && !t.After(time.Now()) {
		c.pastDeadlineSet.Store(true)
		c.mu.Lock()
		if c.deadlineApplied != nil && !c.closed {
			close(c.deadlineApplied)
			c.closed = true
		}
		c.mu.Unlock()
	}
	return err
}

func (c *cancelAfterReadConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 && err == nil {
		c.mu.Lock()
		armed := c.armed
		cancel := c.cancel
		applied := c.deadlineApplied
		c.armed = false
		c.mu.Unlock()

		if armed && cancel != nil {
			cancel()
			select {
			case <-applied:
			case <-time.After(time.Second):
			}
		}
	}
	return n, err
}

func TestBlockingCommandCancelStopRaceDeterministic(t *testing.T) {
	cases := []struct {
		name      string
		reply     string
		wantErr   error
		wantSlice []string
	}{
		{
			name:      "ValueReply",
			reply:     "*2\r\n$1\r\nk\r\n$1\r\nv\r\n",
			wantErr:   nil,
			wantSlice: []string{"k", "v"},
		},
		{
			name:    "NilReply",
			reply:   "$-1\r\n",
			wantErr: Nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &blockingCancelTestServer{
				blockingReply: tc.reply,
			}
			addr := startBlockingCancelTestServer(t, srv)

			var mu sync.Mutex
			var wrapped *cancelAfterReadConn
			dialer := &net.Dialer{}

			rdb := NewClient(&Options{
				Addr:                  addr,
				Protocol:              2,
				DisableIdentity:       true,
				PoolSize:              1,
				MaxRetries:            3,
				ReadTimeout:           5 * time.Second,
				WriteTimeout:          2 * time.Second,
				ContextTimeoutEnabled: true,
				Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
					nc, err := dialer.DialContext(ctx, network, address)
					if err != nil {
						return nil, err
					}
					w := &cancelAfterReadConn{Conn: nc}
					mu.Lock()
					if wrapped == nil {
						wrapped = w
					}
					mu.Unlock()
					return w, nil
				},
			})
			defer rdb.Close()

			// Warm up the pool so we hold the first wrapped conn.
			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("warmup PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 1 {
				t.Fatalf("dials after warmup = %d, want 1", got)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			mu.Lock()
			firstConn := wrapped
			mu.Unlock()
			firstConn.arm(cancel)

			got, err := rdb.BLPop(ctx, 0, "k").Result()
			if err != tc.wantErr {
				t.Fatalf("BLPop err = %v, want %v (must preserve completed reply on stop() race)", err, tc.wantErr)
			}
			if tc.wantErr == nil {
				if len(got) != len(tc.wantSlice) || got[0] != tc.wantSlice[0] || got[1] != tc.wantSlice[1] {
					t.Fatalf("BLPop result = %v, want %v", got, tc.wantSlice)
				}
			}
			if !firstConn.pastDeadlineSet.Load() {
				t.Fatalf("expected cancel AfterFunc to set an expired read deadline before returning reply")
			}

			// Even though the reply succeeded, stop() returned false so the
			// deadline-poisoned connection must be removed and not reused.
			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("follow-up PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 2 {
				t.Fatalf("dials after stop() race + PING = %d, want 2 (poisoned conn must be removed)", got)
			}
		})
	}
}

func TestBlockingCommandCancelStopRaceConcurrent(t *testing.T) {
	srv := &blockingCancelTestServer{
		blockingReply: "*2\r\n$1\r\nk\r\n$1\r\nv\r\n",
		blockingDelay: 200 * time.Microsecond,
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	for i := 0; i < 60; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		delay := time.Duration(i%5) * 100 * time.Microsecond
		go func() {
			time.Sleep(delay)
			cancel()
		}()

		val, err := rdb.BLPop(ctx, 0, "k").Result()
		cancel()

		switch {
		case err == nil:
			if len(val) != 2 || val[0] != "k" || val[1] != "v" {
				t.Fatalf("iter %d: unexpected BLPop value %v", i, val)
			}
		case err == context.Canceled:
			// Expected when cancellation wins.
		default:
			t.Fatalf("iter %d: unexpected BLPop err = %v (%T)", i, err, err)
		}

		// Verify pool health: next command must always get its own clean reply
		// (never a leftover reply or a poisoned deadline).
		got, err := rdb.Get(context.Background(), "health").Result()
		if err != nil || got != "health" {
			t.Fatalf("iter %d: follow-up GET = %q, %v; want \"health\", nil", i, got, err)
		}
	}
}

func TestBlockingCommandContextTimeoutDisabledUnaffected(t *testing.T) {
	srv := &blockingCancelTestServer{
		blockingDelay:  60 * time.Millisecond,
		blockingRecvCh: make(chan string, 4),
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, false)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-srv.blockingRecvCh
		cancel()
	}()

	got, err := rdb.BLPop(ctx, 2*time.Second, "k").Result()
	if err != nil {
		t.Fatalf("ContextTimeoutEnabled=false: BLPop err = %v, want nil (must be unaffected)", err)
	}
	if len(got) != 2 || got[0] != "k" || got[1] != "v" {
		t.Fatalf("BLPop = %v, want [k v]", got)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("follow-up PING failed: %v", err)
	}
	if got := srv.dials.Load(); got != 1 {
		t.Fatalf("dials = %d, want 1 (conn should be reused when ContextTimeoutEnabled=false)", got)
	}
}

func TestNonBlockingCommandPureCancelUnaffected(t *testing.T) {
	srv := &blockingCancelTestServer{
		nonBlockingWait: 60 * time.Millisecond,
	}
	recv := make(chan struct{}, 2)
	srv.onCommand = func(cmd []string, _ net.Conn) (string, bool) {
		if strings.ToUpper(cmd[0]) == "GET" {
			select {
			case recv <- struct{}{}:
			default:
			}
		}
		return "", false
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-recv
		cancel()
	}()

	got, err := rdb.Get(ctx, "hello").Result()
	if err != nil {
		t.Fatalf("non-blocking GET with pure cancel err = %v, want nil (must be unaffected)", err)
	}
	if got != "hello" {
		t.Fatalf("GET = %q, want %q", got, "hello")
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("follow-up PING failed: %v", err)
	}
	if got := srv.dials.Load(); got != 1 {
		t.Fatalf("dials = %d, want 1 (non-blocking conn should be reused)", got)
	}
}

func TestBlockingCommandPureCancelStickyConn(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	srv := &blockingCancelTestServer{
		blockingWaitCh: unblock,
		blockingRecvCh: make(chan string, 4),
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	conn := rdb.Conn()
	defer conn.Close()

	if err := conn.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup conn PING failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := awaitErr(t, time.Second, func() error {
		go func() {
			<-srv.blockingRecvCh
			cancel()
		}()
		return conn.BLPop(ctx, 0, "k").Err()
	}, func() {
		srv.closeAll()
	})
	if err != context.Canceled {
		t.Fatalf("Conn.BLPop(0) err = %v, want context.Canceled", err)
	}

	// StickyConnPool must mark the cancelled connection bad so it is not reused.
	if err := conn.Ping(context.Background()).Err(); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("follow-up Conn.Ping err = %v, want BadConnError wrapping context.Canceled", err)
	}
}

func TestBlockingCommandPreCanceledContextDoesNotSend(t *testing.T) {
	srv := &blockingCancelTestServer{}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := rdb.BLPop(ctx, 0, "k").Err()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("BLPop with pre-canceled ctx err = %v, want context.Canceled", err)
	}
	if got := srv.blockingCmds.Load(); got != 0 {
		t.Fatalf("blocking commands sent = %d, want 0 for pre-canceled ctx", got)
	}
}

func TestBlockingCommandNaturalDeadlinePreserved(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	srv := &blockingCancelTestServer{
		blockingWaitCh: unblock,
	}
	addr := startBlockingCancelTestServer(t, srv)

	rdb := newBlockingCancelClient(addr, 2, true)
	defer rdb.Close()

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	err := rdb.BLPop(ctx, 0, "k").Err()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("BLPop natural deadline err = %v, want context.DeadlineExceeded", err)
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("BLPop natural deadline err = %v (%T), want net.Error with Timeout()=true", err, err)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("follow-up PING failed: %v", err)
	}
	if got := srv.dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2 (timed-out blocking conn must be removed)", got)
	}
}

func TestBlockingCommandCancelStopRaceOnConnectSingleConnPool(t *testing.T) {
	srv := &blockingCancelTestServer{
		blockingReply: "*2\r\n$1\r\nk\r\n$1\r\nv\r\n",
	}
	addr := startBlockingCancelTestServer(t, srv)

	var mu sync.Mutex
	var firstConn *cancelAfterReadConn
	var dialCount atomic.Int32
	var onConnectReplyErr error
	var onConnectReplyVal []string
	dialer := &net.Dialer{}

	rdb := NewClient(&Options{
		Addr:                  addr,
		Protocol:              2,
		DisableIdentity:       true,
		PoolSize:              1,
		MaxRetries:            -1,
		ReadTimeout:           -2, // skip SetReadDeadline on ordinary reads
		WriteTimeout:          2 * time.Second,
		ContextTimeoutEnabled: true,
		Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
			nc, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			w := &cancelAfterReadConn{Conn: nc}
			if dialCount.Add(1) == 1 {
				mu.Lock()
				firstConn = w
				mu.Unlock()
			}
			return w, nil
		},
		OnConnect: func(ctx context.Context, cn *Conn) error {
			if dialCount.Load() != 1 {
				return nil
			}
			childCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			mu.Lock()
			w := firstConn
			mu.Unlock()
			w.arm(cancel)

			onConnectReplyVal, onConnectReplyErr = cn.BLPop(childCtx, 0, "k").Result()
			return nil
		},
	})
	defer rdb.Close()

	// The first command initializes conn #1 whose OnConnect hits the stop() race.
	// Even though OnConnect got the reply and returned nil, the underlying socket
	// must be retired rather than handed to the parent with a poisoned deadline.
	err := rdb.Get(context.Background(), "first").Err()
	if onConnectReplyErr != nil || len(onConnectReplyVal) != 2 || onConnectReplyVal[0] != "k" || onConnectReplyVal[1] != "v" {
		t.Fatalf("OnConnect BLPop = %v, %v; want [k v], nil", onConnectReplyVal, onConnectReplyErr)
	}
	mu.Lock()
	w := firstConn
	mu.Unlock()
	if !w.pastDeadlineSet.Load() {
		t.Fatalf("expected OnConnect cancel AfterFunc to set an expired read deadline")
	}
	if err == nil {
		t.Fatalf("expected initial GET on retired OnConnect socket to fail instead of reusing poisoned conn")
	}

	// Next command must dial a fresh healthy connection and succeed under ReadTimeout: -2.
	got, err := rdb.Get(context.Background(), "second").Result()
	if err != nil || got != "second" {
		t.Fatalf("follow-up GET = %q, %v; want \"second\", nil", got, err)
	}
	if got := srv.dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2 (OnConnect poisoned socket must be retired)", got)
	}
}

// memReplyConn is an in-memory net.Conn that responds to every Write with a
// fixed RESP reply, eliminating kernel TCP jitter from process benchmarks.
type memReplyConn struct {
	reply []byte
	cur   []byte
	pos   int
}

var benchHelloReply = []byte("-ERR unknown command 'hello'\r\n")

func (c *memReplyConn) Read(b []byte) (int, error) {
	src := c.cur
	if len(src) == 0 {
		src = c.reply
	}
	if c.pos >= len(src) {
		c.pos = 0
	}
	n := copy(b, src[c.pos:])
	c.pos += n
	return n, nil
}

func (c *memReplyConn) Write(b []byte) (int, error) {
	c.pos = 0
	if len(b) >= 12 && (b[8] == 'h' || b[8] == 'H') && (b[9] == 'e' || b[9] == 'E') {
		c.cur = benchHelloReply
	} else {
		c.cur = c.reply
	}
	return len(b), nil
}

func (c *memReplyConn) Close() error        { return nil }
func (c *memReplyConn) LocalAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }
func (c *memReplyConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 6379}
}
func (c *memReplyConn) SetDeadline(time.Time) error      { return nil }
func (c *memReplyConn) SetReadDeadline(time.Time) error  { return nil }
func (c *memReplyConn) SetWriteDeadline(time.Time) error { return nil }

func newBenchClient(reply string) *Client {
	return NewClient(&Options{
		Addr:                  "127.0.0.1:6379",
		Protocol:              2,
		DisableIdentity:       true,
		PoolSize:              1,
		MaxRetries:            -1,
		ReadTimeout:           time.Second,
		WriteTimeout:          time.Second,
		ContextTimeoutEnabled: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return &memReplyConn{reply: []byte(reply)}, nil
		},
	})
}

func BenchmarkProcessNonBlockingBackground(b *testing.B) {
	rdb := newBenchClient("$2\r\nok\r\n")
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.Get(ctx, "k").Err(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := rdb.Get(ctx, "k").Err(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessNonBlockingWithCancel(b *testing.B) {
	rdb := newBenchClient("$2\r\nok\r\n")
	defer rdb.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := rdb.Get(ctx, "k").Err(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := rdb.Get(ctx, "k").Err(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessBlockingBackground(b *testing.B) {
	rdb := newBenchClient("*2\r\n$1\r\nk\r\n$1\r\nv\r\n")
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.BLPop(ctx, 0, "k").Err(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := rdb.BLPop(ctx, 0, "k").Err(); err != nil {
			b.Fatal(err)
		}
	}
}
