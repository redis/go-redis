package redis

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

// All connections, including the Sentinel listener, are pipes. synctest.Wait
// can therefore wait for a switch to finish even when no socket should close.
type endpointSentinel struct {
	master     atomic.Value
	replica    atomic.Value
	listener   chan net.Conn
	noReplicas bool
}

func newEndpointSentinel(master string) *endpointSentinel {
	s := &endpointSentinel{listener: make(chan net.Conn, 1)}
	s.master.Store(master)
	s.replica.Store("replica.test:6380")
	return s
}

func (s *endpointSentinel) dial(context.Context, string, string) (net.Conn, error) {
	local, peer := net.Pipe()
	go func() {
		defer peer.Close()
		rd := proto.NewReader(peer)
		for {
			cmd, err := rd.ReadSlice()
			if err != nil {
				return
			}
			reply := "*0\r\n"
			switch cmd[0] {
			case "hello":
				reply = "%0\r\n"
			case "sentinel":
				switch cmd[1] {
				case "get-master-addr-by-name":
					host, port, _ := net.SplitHostPort(s.master.Load().(string))
					reply = fmt.Sprintf("*2\r\n+%s\r\n+%s\r\n", host, port)
				case "replicas":
					if s.noReplicas {
						break
					}
					host, port, _ := net.SplitHostPort(s.replica.Load().(string))
					reply = fmt.Sprintf("*1\r\n*6\r\n+ip\r\n+%s\r\n+port\r\n+%s\r\n+flags\r\n+slave\r\n", host, port)
				}
			case "subscribe":
				s.listener <- peer
				reply = fmt.Sprintf("*3\r\n+subscribe\r\n+%s\r\n:1\r\n", cmd[1])
			}
			if _, err := io.WriteString(peer, reply); err != nil {
				return
			}
		}
	}()
	return local, nil
}

func (s *endpointSentinel) switchTo(t *testing.T, addr string) {
	t.Helper()
	synctest.Wait()
	oldHost, oldPort, _ := net.SplitHostPort(s.master.Swap(addr).(string))
	host, port, _ := net.SplitHostPort(addr)
	msg := fmt.Sprintf("*3\r\n+message\r\n++switch-master\r\n+mymaster %s %s %s %s\r\n", oldHost, oldPort, host, port)
	select {
	case listener := <-s.listener:
		if _, err := io.WriteString(listener, msg); err != nil {
			t.Fatal(err)
		}
		s.listener <- listener
	default:
		t.Fatal("no Sentinel subscription")
	}
	synctest.Wait()
}

type endpointProxyConn struct {
	net.Conn
	remote net.Addr
}

func (c *endpointProxyConn) RemoteAddr() net.Addr { return c.remote }

// Wrap the transport outside the dynamic dialer, just as a user hook can.
type endpointProxyHook struct {
	remote net.Addr
	bypass atomic.Bool
}

func (h *endpointProxyHook) DialHook(next DialHook) DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		nc, err := next(ctx, network, addr)
		if err != nil || h.bypass.Load() {
			return nc, err
		}
		return &endpointProxyConn{Conn: nc, remote: h.remote}, nil
	}
}

func (*endpointProxyHook) ProcessHook(next ProcessHook) ProcessHook { return next }
func (*endpointProxyHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// The old master's proxy looks exactly like the new master's logical address.
// Connections already on the new master have an unrelated physical address.
func TestSentinelFailoverLogicalEndpoints(t *testing.T) {
	for _, mode := range []string{"master", "replica", "master fallback"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const oldMaster = "old.test:6379"
				proxy := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 6381}
				s := newEndpointSentinel(oldMaster)
				s.noReplicas = mode == "master fallback"
				client := NewFailoverClient(&FailoverOptions{
					MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
					Protocol: 2, DisableIdentity: true, ReplicaOnly: mode != "master",
					SentinelDialer: s.dial, Dialer: helloRespondingDialer,
				})
				defer client.Close()
				hook := &endpointProxyHook{remote: proxy}
				hook.bypass.Store(mode == "replica")
				client.AddHook(hook)
				ctx := context.Background()
				open := func() []*pool.Conn {
					t.Helper()
					main, err := client.connPool.NewConn(ctx)
					if err != nil {
						t.Fatal(err)
					}
					pipeline, err := client.getPipelinePool().NewConn(ctx)
					if err != nil {
						t.Fatal(err)
					}
					sub, err := client.pubSub().connWithLock(ctx)
					if err != nil {
						t.Fatal(err)
					}
					return []*pool.Conn{main, pipeline, sub}
				}

				conns := open()
				wantAddr := oldMaster
				if mode == "replica" {
					wantAddr = "replica.test:6380"
				}
				for _, cn := range conns {
					if got := cn.ServingEndpoint(); got != wantAddr {
						t.Errorf("%s endpoint = %q, want %q", cn.PoolName(), got, wantAddr)
					}
					if mode != "replica" && cn.RemoteAddr().String() != proxy.String() {
						t.Errorf("transport lost its peer address: %v", cn.RemoteAddr())
					}
				}

				// Model a concurrent dial that reached the new master between
				// publication of the switch and the walk of its pool.
				var current []*pool.Conn
				if mode != "replica" {
					hook.bypass.Store(true)
					current = open()
					for _, cn := range current {
						cn.SetServingEndpoint(proxy.String())
					}
				}
				synctest.Wait()
				s.switchTo(t, proxy.String())
				for _, cn := range conns {
					if cn.IsClosed() != (mode != "replica") {
						t.Errorf("%s closed=%v after switch, endpoint=%s", cn.PoolName(), cn.IsClosed(), wantAddr)
					}
				}
				for _, cn := range current {
					if cn.IsClosed() {
						t.Errorf("%s closed the new master's connection", cn.PoolName())
					}
				}
			})
		})
	}
}

// Hold a dial outside the pool walk. A stale socket must be rejected even
// when its physical peer is the new master. On failback the very same dial
// is good. A dial whose own lookup discovers the change is good too.
func TestSentinelFailoverLogicalEndpointOverlappingSwitch(t *testing.T) {
	for _, kind := range []string{"pubsub", "main", "pipeline"} {
		for _, event := range []string{"switch", "failback", "own lookup", "replica", "master fallback"} {
			t.Run(kind+"/"+event, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					const a = "a.test:6379"
					proxy := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 6381}
					b := proxy.String()
					s := newEndpointSentinel(a)
					s.noReplicas = event == "master fallback"
					replica := event == "replica"
					var hold atomic.Bool
					entered, release := make(chan struct{}), make(chan struct{})
					client := NewFailoverClient(&FailoverOptions{
						MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
						Protocol: 2, DisableIdentity: true, SentinelDialer: s.dial,
						ReplicaOnly: replica || s.noReplicas,
						Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
							if hold.Swap(false) {
								close(entered)
								select {
								case <-release:
								case <-ctx.Done():
									return nil, ctx.Err()
								}
							}
							nc, err := helloRespondingDialer(ctx, network, addr)
							if addr == a {
								return &endpointProxyConn{Conn: nc, remote: proxy}, err
							}
							return nc, err
						},
					})
					defer client.Close()
					ctx := context.Background()
					first, err := client.connPool.NewConn(ctx)
					if err != nil {
						t.Fatal(err)
					}
					ps := client.pubSub()
					defer ps.Close()
					dial := ps.connWithLock
					switch kind {
					case "main":
						dial = client.connPool.NewConn
					case "pipeline":
						dial = client.getPipelinePool().NewConn
					}
					resume := sync.OnceFunc(func() { close(release) })
					defer resume()
					if event == "own lookup" {
						s.master.Store(b)
					} else {
						hold.Store(true)
					}
					done := make(chan error, 1)
					go func() {
						_, err := dial(ctx)
						done <- err
					}()
					if event != "own lookup" {
						<-entered
						s.switchTo(t, b)
						if event == "failback" {
							s.switchTo(t, a)
						}
						resume()
					}
					err = <-done
					if event == "switch" || s.noReplicas {
						if err != errMasterSwitched || (kind != "pubsub" && !shouldRetry(err, false)) {
							t.Fatalf("stale dial returned %v, want retryable switch", err)
						}
					} else if err != nil {
						t.Fatalf("good dial rejected: %v", err)
					}
					if first.IsClosed() == replica {
						t.Errorf("initial connection closed=%v, replica=%v", first.IsClosed(), replica)
					}
					cn, err := dial(ctx)
					if err != nil {
						t.Fatal(err)
					}
					want := s.master.Load().(string)
					if replica {
						want = "replica.test:6380"
					}
					if cn.ServingEndpoint() != want || cn.IsClosed() {
						t.Errorf("wrong final connection: endpoint %q, closed %v, want %q", cn.ServingEndpoint(), cn.IsClosed(), want)
					}
				})
			})
		}
	}
}

// A lost connection can redial the old master just before failover. Block
// the replacement's resubscribe write and make its physical peer look like
// the new master. Only a walk using the logical endpoint can free the write.
func TestSentinelFailoverSwitchDuringResubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const old = "old.test:6379"
		proxy := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 6381}
		s := newEndpointSentinel(old)
		type attempt struct {
			peer net.Conn
			addr string
		}
		dials := make(chan attempt, 4)
		client := NewFailoverClient(&FailoverOptions{
			MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
			Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
			SentinelDialer: s.dial,
			Dialer: func(_ context.Context, _, addr string) (net.Conn, error) {
				local, peer := net.Pipe()
				dials <- attempt{peer, addr}
				return &endpointProxyConn{Conn: local, remote: proxy}, nil
			},
		})
		defer client.Close()
		ps := client.pubSub()
		defer ps.Close()
		handshake := func(want string) net.Conn {
			t.Helper()
			synctest.Wait()
			select {
			case dial := <-dials:
				if dial.addr != want {
					t.Fatalf("dialed %q, want %q", dial.addr, want)
				}
				if args, err := proto.NewReader(dial.peer).ReadSlice(); err != nil || len(args) == 0 || args[0] != "hello" {
					t.Fatalf("HELLO: %v, %v", args, err)
				}
				if _, err := io.WriteString(dial.peer, "%0\r\n"); err != nil {
					t.Fatal(err)
				}
				return dial.peer
			default:
				t.Fatalf("no dial to %q", want)
				return nil
			}
		}
		readSubscribe := func(peer net.Conn) {
			t.Helper()
			if args, err := proto.NewReader(peer).ReadSlice(); err != nil || len(args) != 2 || args[0] != "subscribe" || args[1] != "ch" {
				t.Fatalf("SUBSCRIBE: %v, %v", args, err)
			}
		}
		started := make(chan error, 1)
		go func() { started <- ps.Subscribe(context.Background(), "ch") }()
		first := handshake(old)
		readSubscribe(first)
		if err := <-started; err != nil {
			t.Fatal(err)
		}
		ch := ps.Channel(WithChannelHealthCheckInterval(0))
		_ = first.Close()
		held := handshake(old)
		defer held.Close()
		if _, err := held.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		s.switchTo(t, proxy.String())
		current := handshake(proxy.String())
		defer current.Close()
		readSubscribe(current)
		if _, err := io.WriteString(current, "*3\r\n+message\r\n+ch\r\n+recovered\r\n"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case m, ok := <-ch:
			if !ok || m.Channel != "ch" || m.Payload != "recovered" {
				t.Fatalf("message after failover: %v", m)
			}
		default:
			t.Fatal("no message after resubscribe")
		}
		if err := ps.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case _, ok := <-ch:
			if ok {
				t.Error("unexpected extra message")
			}
		default:
			t.Error("channel remained open after Close")
		}
	})
}

// Use public commands and a single available connection to check that a
// rejected dial neither receives a command nor consumes the replacement slot.
func TestSentinelFailoverCommandDuringSwitch(t *testing.T) {
	for _, kind := range []string{"main", "pipeline", "idle"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const a, b = "a.test:6379", "b.test:6380"
				s := newEndpointSentinel(a)
				entered, release := make(chan struct{}), make(chan struct{})
				var dials, commands atomic.Int32
				client := NewFailoverClient(&FailoverOptions{
					MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
					Protocol: 2, DisableIdentity: true, SentinelDialer: s.dial,
					PoolSize: 1, MaxActiveConns: 1, MaxRetries: 1, MinRetryBackoff: -1,
					Dialer: func(_ context.Context, _, addr string) (net.Conn, error) {
						if dials.Add(1) == 1 {
							close(entered)
							<-release
						}
						nc, peer := net.Pipe()
						go func() {
							defer peer.Close()
							rd := proto.NewReader(peer)
							for {
								args, err := rd.ReadSlice()
								if err != nil {
									return
								}
								reply := "%0\r\n"
								if args[0] == "ping" {
									commands.Add(1)
									reply = "+" + addr + "\r\n"
								}
								if _, err := io.WriteString(peer, reply); err != nil {
									return
								}
							}
						}()
						return nc, nil
					},
				})
				defer client.Close()
				resume := sync.OnceFunc(func() { close(release) })
				defer resume()
				ctx := context.Background()
				run := func() *StatusCmd {
					if kind == "pipeline" {
						p := client.Pipeline()
						cmd := p.Ping(ctx)
						_, _ = p.Exec(ctx)
						return cmd
					}
					return client.Ping(ctx)
				}
				done := make(chan *StatusCmd, 1)
				if kind == "idle" {
					client.connPool.(*pool.ConnPool).RaiseMinIdleConns(1)
				} else {
					go func() { done <- run() }()
				}
				<-entered
				s.switchTo(t, b)
				resume()
				if kind == "idle" {
					synctest.Wait()
					done <- run()
				}
				if addr, err := (<-done).Result(); err != nil || addr != b {
					t.Errorf("PING reached %q, want %q, error %v", addr, b, err)
				}
				if dials.Load() != 2 || commands.Load() != 1 {
					t.Errorf("dials=%d commands=%d, want 2 and 1", dials.Load(), commands.Load())
				}
			})
		})
	}
}
