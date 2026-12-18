package redisotel

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/auth"
)

const reAuthMetricName = "redis.client.connection.reauth"

// reauthStreamingProvider is a StreamingCredentialsProvider whose Update pushes
// new credentials to every subscribed listener.
type reauthStreamingProvider struct {
	mu          sync.Mutex
	credentials auth.Credentials
	listeners   []auth.CredentialsListener
}

func newReAuthStreamingProvider(username, password string) *reauthStreamingProvider {
	return &reauthStreamingProvider{credentials: auth.NewBasicCredentials(username, password)}
}

func (p *reauthStreamingProvider) Subscribe(listener auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.listeners = append(p.listeners, listener)
	return p.credentials, func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		for i, l := range p.listeners {
			if l == listener {
				p.listeners = append(p.listeners[:i], p.listeners[i+1:]...)
				break
			}
		}
		return nil
	}, nil
}

func (p *reauthStreamingProvider) Update(username, password string) {
	p.mu.Lock()
	creds := auth.NewBasicCredentials(username, password)
	p.credentials = creds
	listeners := append([]auth.CredentialsListener(nil), p.listeners...)
	p.mu.Unlock()
	for _, l := range listeners {
		l.OnNext(creds)
	}
}

// reauthTestServer answers the connection handshake and then applies mode to
// in-place AUTH commands: accept them, reject them, or close the connection
// before replying. initialAuths is the number of AUTH commands that belong to
// the handshake (one for RESP2, zero when HELLO carries the credentials).
type reauthTestServer struct {
	ln           net.Listener
	resp3        bool
	mode         string
	initialAuths int

	mu    sync.Mutex
	conns []net.Conn
	auths int
}

func newReAuthTestServer(t *testing.T, resp3 bool, mode string, initialAuths int) *reauthTestServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &reauthTestServer{ln: ln, resp3: resp3, mode: mode, initialAuths: initialAuths}
	go s.acceptLoop()
	return s
}

func (s *reauthTestServer) addr() string { return s.ln.Addr().String() }

func (s *reauthTestServer) Close() {
	_ = s.ln.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
}

func (s *reauthTestServer) acceptLoop() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns = append(s.conns, c)
		s.mu.Unlock()
		go s.handleConn(c)
	}
}

func (s *reauthTestServer) handleConn(c net.Conn) {
	defer c.Close()
	rd := bufio.NewReader(c)
	for {
		args, err := readReAuthCommand(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToUpper(args[0]) {
		case "HELLO":
			if s.resp3 {
				_, _ = c.Write([]byte("%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n"))
			} else {
				_, _ = c.Write([]byte("-ERR unknown command 'hello'\r\n"))
			}
		case "AUTH":
			s.mu.Lock()
			s.auths++
			n := s.auths
			s.mu.Unlock()
			if n <= s.initialAuths {
				_, _ = c.Write([]byte("+OK\r\n"))
				continue
			}
			switch s.mode {
			case "reject":
				_, _ = c.Write([]byte("-WRONGPASS invalid username-password pair\r\n"))
			case "close":
				return
			default:
				_, _ = c.Write([]byte("+OK\r\n"))
			}
		case "SUBSCRIBE":
			channel := "channel"
			if len(args) > 1 {
				channel = args[1]
			}
			prefix := "*3"
			if s.resp3 {
				prefix = ">3"
			}
			_, _ = fmt.Fprintf(c, "%s\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", prefix, len(channel), channel)
		case "PING":
			_, _ = c.Write([]byte("+PONG\r\n"))
		default:
			_, _ = c.Write([]byte("+OK\r\n"))
		}
	}
}

func readReAuthCommand(rd *bufio.Reader) ([]string, error) {
	line, err := rd.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(line, "*"))
	if err != nil || n <= 0 {
		return nil, nil
	}
	args := make([]string, n)
	for i := range args {
		lenLine, err := rd.ReadString('\n')
		if err != nil {
			return nil, err
		}
		argLen, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(lenLine, "$")))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, argLen+2)
		if _, err := io.ReadFull(rd, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:argLen])
	}
	return args, nil
}

// collectReAuth returns redis.client.connection.reauth counts keyed by
// connection_kind/outcome.
func collectReAuth(t *testing.T, reader *metric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != reAuthMetricName {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is %T, want metricdata.Sum[int64]", m.Name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				kind, _ := dp.Attributes.Value("connection_kind")
				outcome, _ := dp.Attributes.Value("outcome")
				counts[kind.AsString()+"/"+outcome.AsString()] += dp.Value
			}
		}
	}
	return counts
}

func waitForReAuth(t *testing.T, reader *metric.ManualReader, kind, outcome string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		counts := collectReAuth(t, reader)
		if counts[kind+"/"+outcome] > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %s/%s not recorded; got %v", reAuthMetricName, kind, outcome, counts)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStreamingCredentialsReAuthMetric(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
		want string
	}{
		{"pooled accepted", "accept", "accepted"},
		{"pooled rejected", "reject", "rejected"},
		{"pooled transport error", "close", "transport_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetObservabilityForTest()
			t.Cleanup(resetObservabilityForTest)
			reader := metric.NewManualReader()
			initOn(t, reader, NewConfig())

			srv := newReAuthTestServer(t, false, tc.mode, 1)
			defer srv.Close()

			provider := newReAuthStreamingProvider("user", "initial")
			client := redis.NewClient(&redis.Options{
				Addr:                         srv.addr(),
				Protocol:                     2,
				PoolSize:                     1,
				StreamingCredentialsProvider: provider,
			})
			defer client.Close()

			ctx := context.Background()
			conn := client.Conn()
			if err := conn.Ping(ctx).Err(); err != nil {
				t.Fatalf("ping: %v", err)
			}
			provider.Update("user", "rotated")
			_ = conn.Close()

			waitForReAuth(t, reader, "pooled", tc.want)
		})
	}

	for _, tc := range []struct {
		name string
		mode string
		want string
	}{
		{"pubsub accepted", "accept", "accepted"},
		{"pubsub rejected", "reject", "rejected"},
		{"pubsub transport error", "close", "transport_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetObservabilityForTest()
			t.Cleanup(resetObservabilityForTest)
			reader := metric.NewManualReader()
			initOn(t, reader, NewConfig())

			srv := newReAuthTestServer(t, true, tc.mode, 0)
			defer srv.Close()

			provider := newReAuthStreamingProvider("user", "initial")
			client := redis.NewClient(&redis.Options{
				Addr:                         srv.addr(),
				Protocol:                     3,
				PoolSize:                     1,
				StreamingCredentialsProvider: provider,
			})
			defer client.Close()

			ctx := context.Background()
			ps := client.Subscribe(ctx, "reauth-channel")
			defer func() { _ = ps.Close() }()
			if _, err := ps.Receive(ctx); err != nil {
				t.Fatalf("subscribe: %v", err)
			}

			provider.Update("user", "rotated")
			_, _ = ps.ReceiveTimeout(ctx, 200*time.Millisecond)

			waitForReAuth(t, reader, "pubsub", tc.want)
		})
	}
}
