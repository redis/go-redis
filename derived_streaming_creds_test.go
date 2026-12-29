package redis

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/auth"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

type stubStreamingProvider struct {
	mu          sync.Mutex
	credentials auth.Credentials
}

func (s *stubStreamingProvider) Subscribe(listener auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.credentials, func() error { return nil }, nil
}

func TestDerivedClientsCarryStreamingCredentialsManager(t *testing.T) {
	provider := &stubStreamingProvider{
		credentials: auth.NewBasicCredentials("default", "token"),
	}
	c := NewClient(&Options{
		Addr:                         "127.0.0.1:1",
		PoolSize:                     1,
		StreamingCredentialsProvider: provider,
	})
	t.Cleanup(func() { _ = c.Close() })

	if c.streamingCredentialsManager == nil {
		t.Fatal("expected client to create a streamingCredentialsManager")
	}

	conn := c.Conn()
	t.Cleanup(func() { _ = conn.Close() })
	if conn.streamingCredentialsManager == nil {
		t.Fatal("Conn() did not inherit streamingCredentialsManager; cold initConn would panic (#4154)")
	}
	if conn.streamingCredentialsManager != c.streamingCredentialsManager {
		t.Fatal("Conn() should share the parent's streamingCredentialsManager")
	}

	eph := c.EphemeralConn()
	t.Cleanup(func() { _ = eph.Close() })
	if eph.streamingCredentialsManager == nil {
		t.Fatal("EphemeralConn() did not inherit streamingCredentialsManager (#4154)")
	}
	if eph.streamingCredentialsManager != c.streamingCredentialsManager {
		t.Fatal("EphemeralConn() did not inherit the parent's streamingCredentialsManager (#4154)")
	}

	tx := c.newTx()
	t.Cleanup(func() { _ = tx.Close(context.Background()) })
	if tx.streamingCredentialsManager == nil {
		t.Fatal("newTx()/Watch did not inherit streamingCredentialsManager (#4154)")
	}
	if tx.streamingCredentialsManager != c.streamingCredentialsManager {
		t.Fatal("newTx() should share the parent's streamingCredentialsManager")
	}
}

// TestDerivedClientsColdInitConnDoesNotPanic drives the cold initConn path
// of each derived client against an unresponsive net.Pipe. Before #4154 was
// fixed this panicked with a nil streamingCredentialsManager inside
// Listener; now it gets past Listener and fails the handshake on timeout.
func TestDerivedClientsColdInitConnDoesNotPanic(t *testing.T) {
	provider := &stubStreamingProvider{
		credentials: auth.NewBasicCredentials("default", "token"),
	}
	c := NewClient(&Options{
		Addr:                         "127.0.0.1:1",
		PoolSize:                     1,
		StreamingCredentialsProvider: provider,
		ReadTimeout:                  50 * time.Millisecond,
		WriteTimeout:                 50 * time.Millisecond,
	})
	t.Cleanup(func() { _ = c.Close() })

	conn := c.Conn()
	t.Cleanup(func() { _ = conn.Close() })
	eph := c.EphemeralConn()
	t.Cleanup(func() { _ = eph.Close() })
	tx := c.newTx()
	t.Cleanup(func() { _ = tx.Close(context.Background()) })

	for _, tc := range []struct {
		name string
		base *baseClient
	}{
		{name: "Conn", base: &conn.baseClient},
		{name: "EphemeralConn", base: &eph.baseClient},
		{name: "Tx", base: &tx.baseClient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientSide, serverSide := net.Pipe()
			t.Cleanup(func() {
				_ = clientSide.Close()
				_ = serverSide.Close()
			})
			if err := tc.base.initConn(context.Background(), pool.NewConn(clientSide)); err == nil {
				t.Fatal("expected a handshake error from the unresponsive pipe")
			}
		})
	}
}

func TestFailoverClientStreamingCredentials(t *testing.T) {
	provider := &stubStreamingProvider{
		credentials: auth.NewBasicCredentials("default", "token"),
	}
	c := NewFailoverClient(&FailoverOptions{
		MasterName:                   "mymaster",
		SentinelAddrs:                []string{"127.0.0.1:1"},
		PoolSize:                     1,
		StreamingCredentialsProvider: provider,
		ReadTimeout:                  50 * time.Millisecond,
		WriteTimeout:                 50 * time.Millisecond,
	})
	t.Cleanup(func() { _ = c.Close() })

	if c.streamingCredentialsManager == nil {
		t.Fatal("expected failover client to create a streamingCredentialsManager")
	}

	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() {
		_ = clientSide.Close()
		_ = serverSide.Close()
	})
	if err := c.initConn(context.Background(), pool.NewConn(clientSide)); err == nil {
		t.Fatal("expected a handshake error from the unresponsive pipe")
	}

	// The pipeline pool must exist and carry the re-auth hook: removing a
	// conn from it should drop that conn's listener from the manager.
	pp := c.getPipelinePool()
	if pp == nil {
		t.Fatal("expected failover client to build a pipeline pool")
	}
	pipeClient, pipeServer := net.Pipe()
	t.Cleanup(func() { _ = pipeServer.Close() })
	cn := pool.NewConn(pipeClient)
	before, _ := c.streamingCredentialsManager.Listener(cn, nil, nil)
	pp.RemoveWithoutTurn(context.Background(), cn, nil)
	after, _ := c.streamingCredentialsManager.Listener(cn, nil, nil)
	if before == after {
		t.Fatal("pipeline pool has no streaming credentials hook; initStreamingCredentials ran before the pipeline pool was built")
	}
}

type trackingStreamingProvider struct {
	subscribes   atomic.Int32
	unsubscribes atomic.Int32
	credentials  auth.Credentials
}

func (p *trackingStreamingProvider) Subscribe(listener auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	p.subscribes.Add(1)
	return p.credentials, func() error {
		p.unsubscribes.Add(1)
		return nil
	}, nil
}

func (p *trackingStreamingProvider) checkCounts(t *testing.T, wantSubs, wantUnsubs int32) {
	t.Helper()
	if subs, unsubs := p.subscribes.Load(), p.unsubscribes.Load(); subs != wantSubs || unsubs != wantUnsubs {
		t.Fatalf("got %d subscriptions and %d unsubscriptions, want %d and %d", subs, unsubs, wantSubs, wantUnsubs)
	}
}

func TestSentinelClientStreamingCredentials(t *testing.T) {
	t.Run("authenticates_ping_and_wires_pool_hook", func(t *testing.T) {
		provider := &trackingStreamingProvider{
			credentials: auth.NewBasicCredentials("sentinel-user", "secret-token"),
		}

		clientSide, serverSide := net.Pipe()

		var authMu sync.Mutex
		var authUser, authPass string

		serverDone := make(chan struct{})
		go func() {
			defer close(serverDone)
			defer serverSide.Close()
			rd := proto.NewReader(serverSide)
			for {
				args, err := rd.ReadSlice()
				if err != nil {
					return
				}
				if len(args) == 0 {
					continue
				}
				cmd := strings.ToLower(fmt.Sprint(args[0]))
				switch cmd {
				case "hello":
					if _, err := io.WriteString(serverSide, "-ERR unknown command\r\n"); err != nil {
						return
					}
				case "auth":
					authMu.Lock()
					if len(args) >= 3 {
						authUser = fmt.Sprint(args[1])
						authPass = fmt.Sprint(args[2])
					}
					authMu.Unlock()
					if _, err := io.WriteString(serverSide, "+OK\r\n"); err != nil {
						return
					}
				case "ping":
					if _, err := io.WriteString(serverSide, "+PONG\r\n"); err != nil {
						return
					}
				default:
					if _, err := io.WriteString(serverSide, "-ERR unknown command\r\n"); err != nil {
						return
					}
				}
			}
		}()

		sc := NewSentinelClient(&Options{
			Addr:                         "127.0.0.1:26379",
			PoolSize:                     1,
			Protocol:                     2,
			DisableIdentity:              true,
			StreamingCredentialsProvider: provider,
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return clientSide, nil
			},
		})
		t.Cleanup(func() {
			_ = clientSide.Close()
			_ = sc.Close()
		})

		if sc.streamingCredentialsManager == nil {
			t.Fatal("expected SentinelClient to create a streamingCredentialsManager")
		}

		ctx := context.Background()
		pong, err := sc.Ping(ctx).Result()
		if err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		if pong != "PONG" {
			t.Fatalf("Ping = %q, want %q", pong, "PONG")
		}

		authMu.Lock()
		gotUser, gotPass := authUser, authPass
		authMu.Unlock()
		if gotUser != "sentinel-user" || gotPass != "secret-token" {
			t.Fatalf("got auth credentials %q:%q, want %q:%q", gotUser, gotPass, "sentinel-user", "secret-token")
		}

		pipeClient, pipeServer := net.Pipe()
		t.Cleanup(func() {
			_ = pipeClient.Close()
			_ = pipeServer.Close()
		})
		cn := pool.NewConn(pipeClient)
		before, _ := sc.streamingCredentialsManager.Listener(cn, nil, nil)
		sc.connPool.RemoveWithoutTurn(ctx, cn, nil)
		after, _ := sc.streamingCredentialsManager.Listener(cn, nil, nil)
		if before == after {
			t.Fatal("conn pool has no streaming credentials hook; initStreamingCredentials did not wire pool hook")
		}

		provider.checkCounts(t, 1, 0)
		if err := sc.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		provider.checkCounts(t, 1, 1)

		select {
		case <-serverDone:
		case <-time.After(5 * time.Second):
			t.Fatal("server goroutine did not exit")
		}
	})

	t.Run("cold_init_conn_does_not_panic", func(t *testing.T) {
		provider := &stubStreamingProvider{
			credentials: auth.NewBasicCredentials("default", "token"),
		}
		sc := NewSentinelClient(&Options{
			Addr:                         "127.0.0.1:26379",
			PoolSize:                     1,
			StreamingCredentialsProvider: provider,
			ReadTimeout:                  50 * time.Millisecond,
			WriteTimeout:                 50 * time.Millisecond,
		})
		t.Cleanup(func() { _ = sc.Close() })

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() {
			_ = clientSide.Close()
			_ = serverSide.Close()
		})
		if err := sc.initConn(context.Background(), pool.NewConn(clientSide)); err == nil {
			t.Fatal("expected a handshake error from the unresponsive pipe")
		}
	})

	t.Run("pubsub_subscribe_and_close_cleans_up", func(t *testing.T) {
		provider := &trackingStreamingProvider{
			credentials: auth.NewBasicCredentials("sentinel-user", "secret-token"),
		}

		clientSide, serverSide := net.Pipe()

		serverDone := make(chan struct{})
		go func() {
			defer close(serverDone)
			defer serverSide.Close()
			rd := proto.NewReader(serverSide)
			for {
				args, err := rd.ReadSlice()
				if err != nil {
					return
				}
				if len(args) == 0 {
					continue
				}
				cmd := strings.ToLower(fmt.Sprint(args[0]))
				switch cmd {
				case "hello":
					if _, err := io.WriteString(serverSide, "-ERR unknown command\r\n"); err != nil {
						return
					}
				case "auth":
					if _, err := io.WriteString(serverSide, "+OK\r\n"); err != nil {
						return
					}
				case "subscribe":
					if _, err := io.WriteString(serverSide, "*3\r\n$9\r\nsubscribe\r\n$14\r\n+switch-master\r\n:1\r\n"); err != nil {
						return
					}
				default:
					if _, err := io.WriteString(serverSide, "-ERR unknown command\r\n"); err != nil {
						return
					}
				}
			}
		}()

		sc := NewSentinelClient(&Options{
			Addr:                         "127.0.0.1:26379",
			PoolSize:                     1,
			Protocol:                     2,
			DisableIdentity:              true,
			StreamingCredentialsProvider: provider,
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return clientSide, nil
			},
		})
		t.Cleanup(func() {
			_ = clientSide.Close()
			_ = sc.Close()
		})

		ctx := context.Background()
		ps := sc.Subscribe(ctx, "+switch-master")
		t.Cleanup(func() { _ = ps.Close() })

		msg, err := ps.Receive(ctx)
		if err != nil {
			t.Fatalf("Receive failed: %v", err)
		}
		sub, ok := msg.(*Subscription)
		if !ok {
			t.Fatalf("expected *Subscription, got %T", msg)
		}
		if sub.Channel != "+switch-master" {
			t.Fatalf("expected channel %q, got %q", "+switch-master", sub.Channel)
		}

		provider.checkCounts(t, 1, 0)
		if err := ps.Close(); err != nil {
			t.Fatalf("ps.Close failed: %v", err)
		}
		provider.checkCounts(t, 1, 1)
		if err := sc.Close(); err != nil {
			t.Fatalf("sc.Close failed: %v", err)
		}

		provider.checkCounts(t, 1, 1)

		select {
		case <-serverDone:
		case <-time.After(5 * time.Second):
			t.Fatal("server goroutine did not exit")
		}
	})
}
