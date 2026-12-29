package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// TestIsHealthyConnReaderRaceWithSetNetConn is a regression test for a data
// race between isHealthyConn peeking the reply type on cn.rd and a concurrent
// handoff replacing the underlying connection via SetNetConn.
//
// SetNetConn resets cn.rd under readerMu (conn.go). The push-notification peek
// in isHealthyConn read cn.rd without that lock, so a connection popped by Get
// (health-checked before the OnGet state check) races the handoff worker that
// is resetting the same reader.
func TestIsHealthyConnReaderRaceWithSetNetConn(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	// Keep the client socket full of RESP push bytes so connCheck always
	// reports unexpected data and the peek always has a byte to read, which is
	// what drives isHealthyConn into the cn.rd peek branch.
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 4096)
		for i := range buf {
			buf[i] = '>' // proto.RespPush
		}
		for {
			if _, err := c.Write(buf); err != nil {
				return
			}
		}
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	cn := NewConn(client)
	p := &ConnPool{cfg: &Options{PushNotificationsEnabled: true}}

	iterations := 5000
	if testing.Short() {
		iterations = 1000
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			cn.SetNetConn(client)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		now := time.Now().UnixNano()
		for i := 0; i < iterations; i++ {
			p.isHealthyConn(cn, now)
		}
	}()
	close(start)
	wg.Wait()
}

func startOKStreamServer(t *testing.T) (net.Listener, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srvStop := make(chan struct{})
	var srvWg sync.WaitGroup
	var connsMu sync.Mutex
	var conns []net.Conn

	srvWg.Add(1)
	go func() {
		defer srvWg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			conns = append(conns, c)
			connsMu.Unlock()
			srvWg.Add(1)
			go func(conn net.Conn) {
				defer srvWg.Done()
				defer conn.Close()
				data := []byte("+OK\r\n")
				for {
					select {
					case <-srvStop:
						return
					default:
					}
					if _, err := conn.Write(data); err != nil {
						return
					}
				}
			}(c)
		}
	}()

	cleanup := func() {
		close(srvStop)
		_ = ln.Close()
		connsMu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
		srvWg.Wait()
	}
	return ln, cleanup
}

func runConnPoolCloseRace(t *testing.T, prepare func(t *testing.T, cn *Conn)) {
	t.Helper()
	ln, cleanup := startOKStreamServer(t)
	defer cleanup()

	ctx := context.Background()
	runOnce := func() {
		t.Helper()
		p := NewConnPool(&Options{
			Dialer: func(ctx context.Context) (net.Conn, error) {
				return net.Dial("tcp", ln.Addr().String())
			},
			PushNotificationsEnabled: true,
			PoolSize:                 2,
			MaxConcurrentDials:       2,
			PoolTimeout:              time.Second,
		})

		stopReader := make(chan struct{})
		var readerWg sync.WaitGroup
		defer func() {
			// Close while the reader is still running, including on timeout.
			_ = p.Close()
			close(stopReader)
			readerWg.Wait()
		}()

		cn, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		cn.GetStateMachine().Transition(StateInUse)
		p.Put(ctx, cn)

		prepare(t, cn)

		started := make(chan struct{})
		var once sync.Once
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for {
				select {
				case <-stopReader:
					return
				default:
				}
				_ = cn.WithReader(ctx, 50*time.Millisecond, func(rd *proto.Reader) error {
					_, err := rd.ReadReply()
					if err == nil {
						once.Do(func() {
							close(started)
						})
					}
					return err
				})
			}
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for reader to start")
		}
	}
	for i := 0; i < 10; i++ {
		runOnce()
	}
}

func TestConnPoolCloseSkipsUnusableConnHealthCheck(t *testing.T) {
	runConnPoolCloseRace(t, func(t *testing.T, cn *Conn) {
		if !cn.GetStateMachine().TryTransitionFast(StateIdle, StateUnusable) {
			t.Fatalf("failed transition to unusable")
		}
	})
}

func TestConnPoolCloseSkipsHandoffPendingIdleConn(t *testing.T) {
	runConnPoolCloseRace(t, func(t *testing.T, cn *Conn) {
		if err := cn.MarkForHandoff("127.0.0.1:6379", 1); err != nil {
			t.Fatalf("MarkForHandoff: %v", err)
		}
		if err := cn.MarkQueuedForHandoff(); err != nil {
			t.Fatalf("MarkQueuedForHandoff: %v", err)
		}
		cn.GetStateMachine().Transition(StateInitializing)
		cn.GetStateMachine().Transition(StateIdle)
	})
}

type errorCloseConn struct {
	net.Conn
	closeErr error
}

func (c *errorCloseConn) Close() error {
	_ = c.Conn.Close()
	return c.closeErr
}

func TestConnPoolCloseHealthCheckDecisionByConnState(t *testing.T) {
	closeErr := errors.New("boom close")

	setupStalePoolConn := func(t *testing.T, asIdle bool) (*ConnPool, *Conn, net.Conn) {
		t.Helper()
		p1, p2 := net.Pipe()
		wrapped := &errorCloseConn{Conn: p1, closeErr: closeErr}
		p := NewConnPool(&Options{
			Dialer: func(context.Context) (net.Conn, error) {
				return wrapped, nil
			},
			PoolSize:           1,
			MaxConcurrentDials: 1,
			PoolTimeout:        time.Second,
			ConnMaxIdleTime:    10 * time.Millisecond,
		})
		cn, err := p.Get(context.Background())
		if err != nil {
			_ = p2.Close()
			t.Fatalf("get: %v", err)
		}
		if asIdle {
			cn.GetStateMachine().Transition(StateInUse)
		}
		p.Put(context.Background(), cn)
		cn.SetUsedAt(time.Now().Add(-time.Hour))
		return p, cn, p2
	}

	t.Run("idle_stale_suppresses_close_error", func(t *testing.T) {
		p, _, peer := setupStalePoolConn(t, true)
		defer peer.Close()

		err := p.Close()
		if err != nil {
			t.Fatalf("expected close error to be suppressed, got: %v", err)
		}
	})

	t.Run("created_stale_suppresses_close_error", func(t *testing.T) {
		p, cn, peer := setupStalePoolConn(t, false)
		defer peer.Close()

		if state := cn.GetStateMachine().GetState(); state != StateCreated {
			t.Fatalf("expected state %v, got: %v", StateCreated, state)
		}

		err := p.Close()
		if err != nil {
			t.Fatalf("expected close error to be suppressed, got: %v", err)
		}
	})

	t.Run("unusable_stale_skips_health_check", func(t *testing.T) {
		p, cn, peer := setupStalePoolConn(t, true)
		defer peer.Close()

		if !cn.GetStateMachine().TryTransitionFast(StateIdle, StateUnusable) {
			t.Fatalf("failed transition to unusable")
		}

		err := p.Close()
		if !errors.Is(err, closeErr) {
			t.Fatalf("expected closeErr %v, got: %v", closeErr, err)
		}
	})

	t.Run("initializing_stale_skips_health_check", func(t *testing.T) {
		p, cn, peer := setupStalePoolConn(t, true)
		defer peer.Close()

		cn.GetStateMachine().Transition(StateInitializing)

		err := p.Close()
		if !errors.Is(err, closeErr) {
			t.Fatalf("expected closeErr %v, got: %v", closeErr, err)
		}
	})

	t.Run("in_use_stale_skips_health_check", func(t *testing.T) {
		p, cn, peer := setupStalePoolConn(t, true)
		defer peer.Close()

		cn.GetStateMachine().Transition(StateInUse)

		err := p.Close()
		if !errors.Is(err, closeErr) {
			t.Fatalf("expected closeErr %v, got: %v", closeErr, err)
		}
	})

	t.Run("handoff_pending_idle_stale_skips_health_check", func(t *testing.T) {
		p, cn, peer := setupStalePoolConn(t, true)
		defer peer.Close()

		if err := cn.MarkForHandoff("127.0.0.1:6379", 1); err != nil {
			t.Fatalf("MarkForHandoff: %v", err)
		}
		if err := cn.MarkQueuedForHandoff(); err != nil {
			t.Fatalf("MarkQueuedForHandoff: %v", err)
		}
		cn.GetStateMachine().Transition(StateInitializing)
		cn.GetStateMachine().Transition(StateIdle)

		err := p.Close()
		if !errors.Is(err, closeErr) {
			t.Fatalf("expected closeErr %v, got: %v", closeErr, err)
		}
	})
}
