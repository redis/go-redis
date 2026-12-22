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
	t.Cleanup(s.closeAll)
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
		if err != nil || len(args) == 0 {
			if err != nil {
				return
			}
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

func setupBlockingCancelClient(t *testing.T, srv *blockingCancelTestServer, protocol int, ctxTimeout bool) *Client {
	t.Helper()
	addr := startBlockingCancelTestServer(t, srv)
	rdb := NewClient(&Options{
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
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("warmup PING failed: %v", err)
	}
	return rdb
}

func awaitErr(t *testing.T, timeout time.Duration, fn func() error, onTimeout func()) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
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

func TestBlockingCommandPureCancel(t *testing.T) {
	cases := []struct {
		name     string
		protocol int
		deadline time.Duration
		run      func(ctx context.Context, rdb *Client) error
	}{
		{
			name:     "BLPop_0_RESP2",
			protocol: 2,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.BLPop(ctx, 0, "k").Err() },
		},
		{
			name:     "BLPop_0_RESP3",
			protocol: 3,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.BLPop(ctx, 0, "k").Err() },
		},
		{
			name:     "BLPop_5s",
			protocol: 2,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.BLPop(ctx, 5*time.Second, "k").Err() },
		},
		{
			name:     "BLMove_0",
			protocol: 2,
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.BLMove(ctx, "src", "dst", "LEFT", "RIGHT", 0).Err()
			},
		},
		{
			name:     "BZPopMin_5s",
			protocol: 2,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.BZPopMin(ctx, 5*time.Second, "z").Err() },
		},
		{
			name:     "XRead_Block0",
			protocol: 2,
			run: func(ctx context.Context, rdb *Client) error {
				return rdb.XRead(ctx, &XReadArgs{Streams: []string{"s", "$"}, Block: 0}).Err()
			},
		},
		{
			name:     "Wait_5s",
			protocol: 2,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.Wait(ctx, 1, 5*time.Second).Err() },
		},
		{
			name:     "EarlyCancelWithDeadline",
			protocol: 2,
			deadline: 10 * time.Second,
			run:      func(ctx context.Context, rdb *Client) error { return rdb.BLPop(ctx, 0, "k").Err() },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unblock := make(chan struct{})
			defer close(unblock)

			srv := &blockingCancelTestServer{
				resp3:          tc.protocol == 3,
				blockingWaitCh: unblock,
				blockingRecvCh: make(chan string, 4),
			}
			rdb := setupBlockingCancelClient(t, srv, tc.protocol, true)

			var ctx context.Context
			var cancel context.CancelFunc
			if tc.deadline > 0 {
				ctx, cancel = context.WithTimeout(context.Background(), tc.deadline)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()

			err := awaitErr(t, time.Second, func() error {
				go func() {
					<-srv.blockingRecvCh
					cancel()
				}()
				return tc.run(ctx, rdb)
			}, srv.closeAll)
			if err != context.Canceled {
				t.Fatalf("%s err = %v (%T), want context.Canceled", tc.name, err, err)
			}
			if got := srv.blockingCmds.Load(); got != 1 {
				t.Fatalf("%s sent %d times, want 1 (must not retry after write)", tc.name, got)
			}
			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("follow-up PING failed: %v", err)
			}
			if got := srv.dials.Load(); got != 2 {
				t.Fatalf("dials = %d, want 2 (cancelled conn must not be reused)", got)
			}
		})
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
	connClosed      atomic.Bool
}

func (c *cancelAfterReadConn) Close() error {
	c.connClosed.Store(true)
	return c.Conn.Close()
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

func newCancelAfterReadDialer() (
	dial func(ctx context.Context, network, addr string) (net.Conn, error),
	firstConn func() *cancelAfterReadConn,
	dialCount *atomic.Int32,
) {
	var mu sync.Mutex
	var first *cancelAfterReadConn
	var count atomic.Int32
	base := &net.Dialer{}

	dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		nc, err := base.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		w := &cancelAfterReadConn{Conn: nc}
		if count.Add(1) == 1 {
			mu.Lock()
			first = w
			mu.Unlock()
		}
		return w, nil
	}
	firstConn = func() *cancelAfterReadConn {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
	return dial, firstConn, &count
}

func TestBlockingCommandCancelStopRace(t *testing.T) {
	t.Run("Pool", func(t *testing.T) {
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
				srv := &blockingCancelTestServer{blockingReply: tc.reply}
				addr := startBlockingCancelTestServer(t, srv)
				dial, firstConn, _ := newCancelAfterReadDialer()

				rdb := NewClient(&Options{
					Addr:                  addr,
					Protocol:              2,
					DisableIdentity:       true,
					PoolSize:              1,
					MaxRetries:            3,
					ReadTimeout:           5 * time.Second,
					WriteTimeout:          2 * time.Second,
					ContextTimeoutEnabled: true,
					Dialer:                dial,
				})
				defer rdb.Close()

				if err := rdb.Ping(context.Background()).Err(); err != nil {
					t.Fatalf("warmup PING failed: %v", err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				firstConn().arm(cancel)

				got, err := rdb.BLPop(ctx, 0, "k").Result()
				if err != tc.wantErr {
					t.Fatalf("BLPop err = %v, want %v (must preserve completed reply on stop() race)", err, tc.wantErr)
				}
				if tc.wantErr == nil && (len(got) != len(tc.wantSlice) || got[0] != tc.wantSlice[0] || got[1] != tc.wantSlice[1]) {
					t.Fatalf("BLPop result = %v, want %v", got, tc.wantSlice)
				}
				if !firstConn().pastDeadlineSet.Load() {
					t.Fatalf("expected cancel AfterFunc to set an expired read deadline before returning reply")
				}
				if err := rdb.Ping(context.Background()).Err(); err != nil {
					t.Fatalf("follow-up PING failed: %v", err)
				}
				if got := srv.dials.Load(); got != 2 {
					t.Fatalf("dials after stop() race + PING = %d, want 2 (poisoned conn must be removed)", got)
				}
			})
		}
	})

	t.Run("OnConnectSingleConnPool", func(t *testing.T) {
		srv := &blockingCancelTestServer{blockingReply: "*2\r\n$1\r\nk\r\n$1\r\nv\r\n"}
		addr := startBlockingCancelTestServer(t, srv)
		dial, firstConn, dialCount := newCancelAfterReadDialer()

		var onConnectErr error
		var onConnectVal []string
		rdb := NewClient(&Options{
			Addr:                  addr,
			Protocol:              2,
			DisableIdentity:       true,
			PoolSize:              1,
			MaxRetries:            -1,
			ReadTimeout:           -2, // skip SetReadDeadline on ordinary reads
			WriteTimeout:          2 * time.Second,
			ContextTimeoutEnabled: true,
			Dialer:                dial,
			OnConnect: func(ctx context.Context, cn *Conn) error {
				if dialCount.Load() != 1 {
					return nil
				}
				childCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				firstConn().arm(cancel)
				onConnectVal, onConnectErr = cn.BLPop(childCtx, 0, "k").Result()
				return nil
			},
		})
		defer rdb.Close()

		// Even though OnConnect got the reply and returned nil, the underlying
		// SingleConnPool socket must be retired rather than reused under ReadTimeout: -2.
		err := rdb.Get(context.Background(), "first").Err()
		if onConnectErr != nil || len(onConnectVal) != 2 || onConnectVal[0] != "k" || onConnectVal[1] != "v" {
			t.Fatalf("OnConnect BLPop = %v, %v; want [k v], nil", onConnectVal, onConnectErr)
		}
		if !firstConn().pastDeadlineSet.Load() {
			t.Fatalf("expected OnConnect cancel AfterFunc to set an expired read deadline")
		}
		if err == nil {
			t.Fatalf("expected initial GET on retired OnConnect socket to fail instead of reusing poisoned conn")
		}

		got, err := rdb.Get(context.Background(), "second").Result()
		if err != nil || got != "second" {
			t.Fatalf("follow-up GET = %q, %v; want \"second\", nil", got, err)
		}
		if got := srv.dials.Load(); got != 2 {
			t.Fatalf("dials = %d, want 2 (OnConnect poisoned socket must be retired)", got)
		}
	})

	t.Run("StickyConn", func(t *testing.T) {
		srv := &blockingCancelTestServer{blockingReply: "*2\r\n$1\r\nk\r\n$1\r\nv\r\n"}
		addr := startBlockingCancelTestServer(t, srv)
		dial, firstConn, _ := newCancelAfterReadDialer()

		rdb := NewClient(&Options{
			Addr:                  addr,
			Protocol:              2,
			DisableIdentity:       true,
			PoolSize:              1,
			MaxRetries:            3,
			ReadTimeout:           5 * time.Second,
			WriteTimeout:          2 * time.Second,
			ContextTimeoutEnabled: true,
			Dialer:                dial,
		})
		defer rdb.Close()

		conn := rdb.Conn()
		if err := conn.Ping(context.Background()).Err(); err != nil {
			_ = conn.Close()
			t.Fatalf("warmup conn PING failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		firstConn().arm(cancel)

		got, err := conn.BLPop(ctx, 0, "k").Result()
		if err != nil || len(got) != 2 || got[0] != "k" || got[1] != "v" {
			_ = conn.Close()
			t.Fatalf("Conn.BLPop = %v, %v; want [k v], nil", got, err)
		}
		if !firstConn().pastDeadlineSet.Load() {
			_ = conn.Close()
			t.Fatalf("expected cancel AfterFunc to set an expired read deadline")
		}
		if !firstConn().connClosed.Load() {
			_ = conn.Close()
			t.Fatalf("expected underlying sticky socket to be closed before Conn.Close()")
		}
		if err := conn.Ping(context.Background()).Err(); err == nil || !errors.Is(err, context.Canceled) {
			_ = conn.Close()
			t.Fatalf("follow-up Conn.Ping err = %v, want BadConnError wrapping context.Canceled", err)
		}
		if err := conn.Close(); err != nil {
			t.Fatalf("Conn.Close() err = %v", err)
		}
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			t.Fatalf("parent PING after Conn.Close() failed: %v", err)
		}
		if got := srv.dials.Load(); got != 2 {
			t.Fatalf("dials = %d, want 2", got)
		}
	})

	t.Run("Concurrent", func(t *testing.T) {
		srv := &blockingCancelTestServer{
			blockingReply: "*2\r\n$1\r\nk\r\n$1\r\nv\r\n",
			blockingDelay: 200 * time.Microsecond,
		}
		rdb := setupBlockingCancelClient(t, srv, 2, true)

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
			default:
				t.Fatalf("iter %d: unexpected BLPop err = %v (%T)", i, err, err)
			}

			got, err := rdb.Get(context.Background(), "health").Result()
			if err != nil || got != "health" {
				t.Fatalf("iter %d: follow-up GET = %q, %v; want \"health\", nil", i, got, err)
			}
		}
	})
}

func TestBlockingCommandUnaffectedPaths(t *testing.T) {
	t.Run("ContextTimeoutDisabled", func(t *testing.T) {
		srv := &blockingCancelTestServer{
			blockingDelay:  60 * time.Millisecond,
			blockingRecvCh: make(chan string, 4),
		}
		rdb := setupBlockingCancelClient(t, srv, 2, false)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-srv.blockingRecvCh
			cancel()
		}()

		got, err := rdb.BLPop(ctx, 2*time.Second, "k").Result()
		if err != nil || len(got) != 2 || got[0] != "k" || got[1] != "v" {
			t.Fatalf("ContextTimeoutEnabled=false: BLPop = %v, %v; want [k v], nil", got, err)
		}
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			t.Fatalf("follow-up PING failed: %v", err)
		}
		if got := srv.dials.Load(); got != 1 {
			t.Fatalf("dials = %d, want 1 (conn should be reused when ContextTimeoutEnabled=false)", got)
		}
	})

	t.Run("NonBlockingPureCancel", func(t *testing.T) {
		recv := make(chan struct{}, 2)
		srv := &blockingCancelTestServer{
			nonBlockingWait: 60 * time.Millisecond,
			onCommand: func(cmd []string, _ net.Conn) (string, bool) {
				if strings.ToUpper(cmd[0]) == "GET" {
					select {
					case recv <- struct{}{}:
					default:
					}
				}
				return "", false
			},
		}
		rdb := setupBlockingCancelClient(t, srv, 2, true)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-recv
			cancel()
		}()

		got, err := rdb.Get(ctx, "hello").Result()
		if err != nil || got != "hello" {
			t.Fatalf("non-blocking GET with pure cancel = %q, %v; want \"hello\", nil", got, err)
		}
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			t.Fatalf("follow-up PING failed: %v", err)
		}
		if got := srv.dials.Load(); got != 1 {
			t.Fatalf("dials = %d, want 1 (non-blocking conn should be reused)", got)
		}
	})
}

func TestBlockingCommandPureCancelStickyConn(t *testing.T) {
	runCancel := func(t *testing.T, label string, c Cmdable, recvCh <-chan string, peerClosed <-chan struct{}, srv *blockingCancelTestServer) error {
		t.Helper()
		if err := c.Ping(context.Background()).Err(); err != nil {
			t.Fatalf("warmup %s PING failed: %v", label, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := awaitErr(t, time.Second, func() error {
			go func() {
				<-recvCh
				cancel()
			}()
			return c.BLPop(ctx, 0, "k").Err()
		}, srv.closeAll)
		if err != context.Canceled {
			t.Fatalf("%s.BLPop(0) err = %v, want context.Canceled", label, err)
		}
		select {
		case <-peerClosed:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("server did not observe socket EOF before %s.Close()", label)
		}
		if pingErr := c.Ping(context.Background()).Err(); pingErr == nil || !errors.Is(pingErr, context.Canceled) {
			t.Fatalf("follow-up %s.Ping err = %v, want BadConnError wrapping context.Canceled", label, pingErr)
		}
		return err
	}

	for _, name := range []string{"Conn", "Tx"} {
		t.Run(name, func(t *testing.T) {
			recvCh := make(chan string, 4)
			peerClosed := make(chan struct{})
			var closedOnce sync.Once
			srv := &blockingCancelTestServer{
				onCommand: func(cmd []string, c net.Conn) (string, bool) {
					if strings.ToUpper(cmd[0]) != "BLPOP" {
						return "", false
					}
					select {
					case recvCh <- "BLPOP":
					default:
					}
					var buf [1]byte
					if _, err := c.Read(buf[:]); err != nil {
						closedOnce.Do(func() { close(peerClosed) })
					}
					return "", true
				},
			}
			rdb := setupBlockingCancelClient(t, srv, 2, true)

			if name == "Conn" {
				conn := rdb.Conn()
				_ = runCancel(t, "Conn", conn, recvCh, peerClosed, srv)
				if err := conn.Close(); err != nil {
					t.Fatalf("Conn.Close() err = %v", err)
				}
			} else {
				err := rdb.Watch(context.Background(), func(tx *Tx) error {
					return runCancel(t, "Tx", tx, recvCh, peerClosed, srv)
				}, "wk")
				if err != context.Canceled {
					t.Fatalf("Watch err = %v, want context.Canceled", err)
				}
			}

			if err := rdb.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("parent PING after Close() failed: %v", err)
			}
			if got := srv.dials.Load(); got != 2 {
				t.Fatalf("dials = %d, want 2 (pool turn must be released on Close)", got)
			}
		})
	}
}
func TestBlockingCommandPreCanceledContextDoesNotSend(t *testing.T) {
	srv := &blockingCancelTestServer{}
	rdb := setupBlockingCancelClient(t, srv, 2, true)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := rdb.BLPop(ctx, 0, "k").Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("BLPop with pre-canceled ctx err = %v, want context.Canceled", err)
	}
	if got := srv.blockingCmds.Load(); got != 0 {
		t.Fatalf("blocking commands sent = %d, want 0 for pre-canceled ctx", got)
	}
}

func TestBlockingCommandNaturalDeadlinePreserved(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	srv := &blockingCancelTestServer{blockingWaitCh: unblock}
	rdb := setupBlockingCancelClient(t, srv, 2, true)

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

func benchProcess(b *testing.B, reply string, withCancel bool, run func(context.Context, *Client) error) {
	b.Helper()
	rdb := NewClient(&Options{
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
	defer rdb.Close()

	ctx := context.Background()
	if withCancel {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	if err := run(ctx, rdb); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := run(ctx, rdb); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessNonBlockingBackground(b *testing.B) {
	benchProcess(b, "$2\r\nok\r\n", false, func(ctx context.Context, rdb *Client) error {
		return rdb.Get(ctx, "k").Err()
	})
}

func BenchmarkProcessNonBlockingWithCancel(b *testing.B) {
	benchProcess(b, "$2\r\nok\r\n", true, func(ctx context.Context, rdb *Client) error {
		return rdb.Get(ctx, "k").Err()
	})
}

func BenchmarkProcessBlockingBackground(b *testing.B) {
	benchProcess(b, "*2\r\n$1\r\nk\r\n$1\r\nv\r\n", false, func(ctx context.Context, rdb *Client) error {
		return rdb.BLPop(ctx, 0, "k").Err()
	})
}

func BenchmarkProcessBlockingWithCancel(b *testing.B) {
	benchProcess(b, "*2\r\n$1\r\nk\r\n$1\r\nv\r\n", true, func(ctx context.Context, rdb *Client) error {
		return rdb.BLPop(ctx, 0, "k").Err()
	})
}
