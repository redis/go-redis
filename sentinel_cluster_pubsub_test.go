package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// Each SUBSCRIBE produces one message identifying the serving node. The
// server then stays connected and silent until the client closes the socket.
func clusterSubscriptionDialer(_ context.Context, _, addr string) (net.Conn, error) {
	local, peer := net.Pipe()
	go func() {
		defer peer.Close()
		rd := proto.NewReader(peer)
		for {
			args, err := rd.ReadSlice()
			if err != nil {
				return
			}
			reply := "%0\r\n"
			if args[0] == "subscribe" && len(args) == 2 && args[1] == "ch" {
				reply = "*3\r\n+subscribe\r\n+ch\r\n:1\r\n" +
					fmt.Sprintf("*3\r\n+message\r\n+ch\r\n+%s\r\n", addr)
			}
			if args[0] == "psubscribe" && len(args) == 2 && args[1] == "c*" {
				reply = "*3\r\n+psubscribe\r\n+c*\r\n:1\r\n" +
					fmt.Sprintf("*4\r\n+pmessage\r\n+c*\r\n+ch\r\n+%s\r\n", addr)
			}
			if _, err := io.WriteString(peer, reply); err != nil {
				return
			}
		}
	}()
	return local, nil
}

func expectClusterSubscription(t *testing.T, ch <-chan *Message, addr string) {
	t.Helper()
	synctest.Wait()
	select {
	case msg, ok := <-ch:
		if !ok || msg.Channel != "ch" || msg.Payload != addr {
			t.Fatalf("got %v, want message from %s", msg, addr)
		}
	default:
		t.Fatalf("no SUBSCRIBE and delivery from %s on the original channel", addr)
	}
}

func TestSentinelClusterPubSubPromotion(t *testing.T) {
	for _, mode := range []string{"master", "replica", "direct node", "ordinary cluster"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const a, b, r = "127.0.0.1:6379", "127.0.0.1:6381", "replica.test:6380"
				ctx := context.Background()
				s := newEndpointSentinel(a)
				first := a
				if mode == "replica" {
					first = r // A third node remains a replica throughout.
				} else {
					s.replica.Store(b)
				}
				var client *ClusterClient
				if mode == "ordinary cluster" {
					// Numeric endpoints keep automatic endpoint detection off DNS.
					client = NewClusterClient(&ClusterOptions{
						Protocol: 2, DisableIdentity: true, Dialer: clusterSubscriptionDialer,
						ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
							return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{
								{Addr: s.master.Load().(string)}, {Addr: s.replica.Load().(string)},
							}}}, nil
						},
					})
				} else {
					client = NewFailoverClusterClient(&FailoverOptions{
						MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
						Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
						SentinelDialer: s.dial, Dialer: clusterSubscriptionDialer, ReplicaOnly: mode == "replica",
					})
				}
				// Drain any background reload cooldown before exiting synctest.
				defer time.Sleep(time.Second)
				defer client.Close()
				master := func(want string) *Client {
					t.Helper()
					node, err := client.MasterForKey(ctx, "ch")
					if err != nil || node.Options().Addr != want {
						t.Fatalf("MasterForKey = %v, %v, want %s", node, err, want)
					}
					return node
				}
				old := master(a)
				subscribe := client.Subscribe
				if mode == "direct node" {
					subscribe = old.Subscribe
				}
				ps := subscribe(ctx, "ch")
				defer ps.Close()
				ch := ps.Channel(WithChannelHealthCheckInterval(0))
				expectClusterSubscription(t, ch, first)
				original, err := ps.connWithLock(ctx)
				if err != nil {
					t.Fatal(err)
				}
				// Finish the initial listener-triggered reload before promoting B.
				time.Sleep(time.Second)
				synctest.Wait()
				if _, err := client.state.Reload(ctx); err != nil {
					t.Fatal(err)
				}
				if original.IsClosed() {
					t.Fatal("unchanged topology closed the subscription")
				}
				if mode != "replica" {
					s.replica.Store(a) // A remains in the topology after demotion.
				}
				if mode == "ordinary cluster" {
					s.master.Store(b)
					client.ReloadState(ctx)
					synctest.Wait()
				} else {
					s.switchTo(t, b)
				}
				master(b)
				if mode == "master" {
					expectClusterSubscription(t, ch, b)
					if !original.IsClosed() {
						t.Fatal("old master connection still open")
					}
					// A fresh lookup can also discover a change without a notification.
					s.master.Store(a)
					s.replica.Store(b)
					if _, err := client.state.Reload(ctx); err != nil {
						t.Fatal(err)
					}
					master(a)
					expectClusterSubscription(t, ch, a)
				} else if got, err := ps.connWithLock(ctx); err != nil || got != original || original.IsClosed() {
					t.Fatalf("switch disturbed the original %s subscription: %v", mode, err)
				}
				if stats := client.PoolStats().PubSubStats; stats.Active != 1 || stats.Created != stats.Untracked+1 {
					t.Fatalf("unexpected subscription counts: %+v", stats)
				}
			})
		})
	}
}

func TestSentinelClusterPubSubSwitchDuringReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const a, b = "127.0.0.1:6379", "127.0.0.1:6381"
		ctx := context.Background()
		s := newEndpointSentinel(a)
		client := newSentinelPubSubTestClient(s)
		defer time.Sleep(time.Second)
		defer client.Close()

		loaded, resume := make(chan struct{}), make(chan struct{})
		held := false
		armed := make(chan struct{})
		load := client.state.load
		client.state.load = func(ctx context.Context) (*clusterState, error) {
			state, err := load(ctx)
			select {
			case <-armed:
				if !held {
					held = true
					close(loaded)
					<-resume
				}
			default:
			}
			return state, err
		}
		ps := client.Subscribe(ctx, "ch")
		defer ps.Close()
		ch := ps.Channel(WithChannelHealthCheckInterval(0))
		expectClusterSubscription(t, ch, a)
		time.Sleep(time.Second)
		synctest.Wait()

		close(armed)
		client.ReloadState(ctx)
		<-loaded
		s.switchTo(t, b)
		close(resume)
		time.Sleep(time.Second)
		expectClusterSubscription(t, ch, b)
	})
}

func TestSentinelClusterPatternPubSubFollowsPromotionAfterReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const a, b = "127.0.0.1:6379", "127.0.0.1:6381"
		ctx := context.Background()
		s := newEndpointSentinel(a)
		s.noReplicas = true
		client := newSentinelPubSubTestClient(s)
		defer time.Sleep(time.Second)
		defer client.Close()
		ps := client.PSubscribe(ctx, "c*")
		defer ps.Close()
		ch := ps.Channel(WithChannelHealthCheckInterval(0))
		expectClusterSubscription(t, ch, a)
		original, err := ps.connWithLock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := original.Close(); err != nil {
			t.Fatal(err)
		}
		expectClusterSubscription(t, ch, a)

		time.Sleep(time.Second)
		s.switchTo(t, b)
		time.Sleep(time.Second)
		expectClusterSubscription(t, ch, b)
	})
}

func newSentinelPubSubTestClient(s *endpointSentinel) *ClusterClient {
	return NewFailoverClusterClient(&FailoverOptions{
		MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
		Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
		SentinelDialer: s.dial, Dialer: clusterSubscriptionDialer,
	})
}

// A switch can walk A's pool before the dial returns or during HELLO.
// Neither order may strand the subscriber or make the switch terminal.
func TestSentinelClusterPubSubPending(t *testing.T) {
	for _, stage := range []string{"dial", "hello"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const a, b = "a.test:6379", "b.test:6379"
				ctx := context.Background()
				s := newEndpointSentinel(a)
				entered, release := make(chan struct{}), make(chan struct{})
				resume := sync.OnceFunc(func() { close(release) })
				client := NewFailoverClusterClient(&FailoverOptions{
					MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
					Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
					SentinelDialer: s.dial,
					Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
						if addr == a {
							if stage == "hello" {
								local, peer := net.Pipe()
								go func() {
									defer peer.Close()
									if _, err := proto.NewReader(peer).ReadSlice(); err == nil {
										close(entered)
										_, _ = io.Copy(io.Discard, peer)
									}
								}()
								return local, nil
							}
							close(entered)
							<-release
						}
						return clusterSubscriptionDialer(ctx, network, addr)
					},
				})
				defer time.Sleep(time.Second)
				defer client.Close()
				ps := client.Subscribe(ctx)
				defer ps.Close()
				defer resume()
				done := make(chan error, 1)
				go func() { done <- ps.Subscribe(ctx, "ch") }()
				<-entered
				time.Sleep(time.Second)
				s.switchTo(t, b)
				resume()
				synctest.Wait()
				select {
				case err := <-done:
					if err == nil || errors.Is(err, ErrClosed) {
						t.Fatalf("interrupted subscription returned %v, want a retryable error", err)
					}
				default:
					t.Fatal("subscription still blocked on the old master")
				}
				expectClusterSubscription(t, ps.Channel(WithChannelHealthCheckInterval(0)), b)
			})
		})
	}
}
