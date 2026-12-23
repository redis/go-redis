package redis

import (
	"bufio"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/auth"
	"github.com/redis/go-redis/v9/maintnotifications"
)

func waitForCount(t *testing.T, rec *countingRecorder, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rec.get(key) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s count = %d, want %d", key, rec.get(key), want)
}

func reauthTestClient(t *testing.T, addr string, provider auth.StreamingCredentialsProvider, rec *countingRecorder) *Client {
	t.Helper()
	client := NewClient(&Options{
		Addr:                         addr,
		Protocol:                     2,
		PoolSize:                     1,
		StreamingCredentialsProvider: provider,
		OTelRecorder:                 rec,
		ReadTimeout:                  2 * time.Second,
		WriteTimeout:                 2 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func triggerPooledReAuth(t *testing.T, client *Client, provider *capturingCredentialsProvider) {
	t.Helper()
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("initial ping: %v", err)
	}
	cn, err := client.connPool.Get(ctx)
	if err != nil {
		t.Fatalf("get conn: %v", err)
	}
	listener := provider.capturedListener()
	if listener == nil {
		t.Fatal("provider was never subscribed")
	}
	listener.OnNext(auth.NewBasicCredentials("rotated", "secret"))
	client.connPool.Put(ctx, cn)
}

func TestReAuthMetricsPooledOutcomes(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		srv := startMockRESP2Server(t)
		defer srv.Close()
		rec := newCountingRecorder()
		provider := &capturingCredentialsProvider{}
		client := reauthTestClient(t, srv.Addr(), provider, rec)

		triggerPooledReAuth(t, client, provider)
		waitForCount(t, rec, "reauth:pooled:accepted", 1)
	})

	t.Run("rejected", func(t *testing.T) {
		srv := startAuthRejectingServer(t)
		defer srv.Close()
		rec := newCountingRecorder()
		provider := &capturingCredentialsProvider{}
		client := reauthTestClient(t, srv.Addr(), provider, rec)

		triggerPooledReAuth(t, client, provider)
		waitForCount(t, rec, "reauth:pooled:rejected", 1)
	})

	t.Run("transport error", func(t *testing.T) {
		srv := startDropOnReAuthServer(t)
		defer srv.Close()
		rec := newCountingRecorder()
		provider := &capturingCredentialsProvider{}
		client := reauthTestClient(t, srv.Addr(), provider, rec)

		triggerPooledReAuth(t, client, provider)
		waitForCount(t, rec, "reauth:pooled:transport_error", 1)
	})

	t.Run("initial handshake and provider errors are not counted", func(t *testing.T) {
		srv := startMockRESP2Server(t)
		defer srv.Close()
		rec := newCountingRecorder()
		provider := &capturingCredentialsProvider{}
		client := reauthTestClient(t, srv.Addr(), provider, rec)

		ctx := context.Background()
		if err := client.Ping(ctx).Err(); err != nil {
			t.Fatalf("ping: %v", err)
		}
		listener := provider.capturedListener()
		if listener == nil {
			t.Fatal("provider was never subscribed")
		}
		listener.OnError(context.DeadlineExceeded)
		time.Sleep(50 * time.Millisecond)
		rec.mu.Lock()
		counts := make(map[string]int, len(rec.counts))
		for k, n := range rec.counts {
			counts[k] = n
		}
		rec.mu.Unlock()
		for k, n := range counts {
			if strings.HasPrefix(k, "reauth:") && n != 0 {
				t.Fatalf("unexpected reauth metric %s=%d", k, n)
			}
		}
	})
}

func TestReAuthMetricsPubSubOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome string
		run     func(t *testing.T, ps *PubSub, server net.Conn)
	}{
		{
			name:    "accepted",
			outcome: ReAuthOutcomeAccepted,
			run: func(t *testing.T, ps *PubSub, server net.Conn) {
				writeFrames(server,
					"+OK\r\n",
					">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nm1\r\n",
				)
				msg, err := ps.ReceiveTimeout(context.Background(), time.Second)
				if err != nil {
					t.Fatalf("ReceiveTimeout: %v", err)
				}
				if m, ok := msg.(*Message); !ok || m.Payload != "m1" {
					t.Fatalf("message = %#v, want m1", msg)
				}
			},
		},
		{
			name:    "rejected",
			outcome: ReAuthOutcomeRejected,
			run: func(t *testing.T, ps *PubSub, server net.Conn) {
				writeFrames(server, "-WRONGPASS invalid username-password pair\r\n")
				if _, err := ps.ReceiveTimeout(context.Background(), time.Second); err == nil {
					t.Fatal("expected AUTH rejection error")
				}
			},
		},
		{
			name:    "transport error",
			outcome: ReAuthOutcomeTransportError,
			run: func(t *testing.T, ps *PubSub, server net.Conn) {
				_ = server.Close()
				if _, err := ps.ReceiveTimeout(context.Background(), time.Second); err == nil {
					t.Fatal("expected read error")
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newCountingRecorder()
			SetOTelRecorder(rec)
			t.Cleanup(func() { SetOTelRecorder(nil) })

			ps, _, server, _ := authPendingPubSub(t)
			tc.run(t, ps, server)
			waitForCount(t, rec, "reauth:pubsub:"+tc.outcome, 1)
			if got := rec.get("reauth:pubsub:" + tc.outcome); got != 1 {
				t.Fatalf("pubsub %s count = %d, want 1", tc.outcome, got)
			}
		})
	}
}

// dropOnReAuthServer accepts the initial handshake and closes the connection
// when a second AUTH arrives, so the re-auth write or read fails without an
// answer.
type dropOnReAuthServer struct {
	ln net.Listener
	mu sync.Mutex
	// per connection AUTH count
	auths map[net.Conn]int
}

func startDropOnReAuthServer(t *testing.T) *dropOnReAuthServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &dropOnReAuthServer{ln: ln, auths: map[net.Conn]int{}}
	go s.Serve()
	return s
}

func (s *dropOnReAuthServer) Addr() string { return s.ln.Addr().String() }
func (s *dropOnReAuthServer) Close()       { _ = s.ln.Close() }

func (s *dropOnReAuthServer) Serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(c)
	}
}

func (s *dropOnReAuthServer) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		name := strings.ToUpper(args[0])
		if name == "HELLO" {
			_, _ = c.Write([]byte("-ERR unknown command 'hello'\r\n"))
			continue
		}
		if name == "AUTH" {
			s.mu.Lock()
			s.auths[c]++
			n := s.auths[c]
			s.mu.Unlock()
			if n > 1 {
				return
			}
		}
		_, _ = c.Write([]byte("+OK\r\n"))
	}
}
