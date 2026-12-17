package redis_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// A dial that returns a connection despite cancellation must not start HELLO
// after Close missed it. Once HELLO is in flight, cancellation alone is not
// enough: a peer can keep the socket open forever without answering.
func TestSentinelPubSubCloseInterruptsInitialization(t *testing.T) {
	for _, owner := range []string{"client", "subscription"} {
		for _, stage := range []string{"dial", "late connection", "hello", "subscribe"} {
			t.Run(owner+"/"+stage, func(t *testing.T) {
				var master atomic.Value
				master.Store("master.test:6379")
				sentinel := newFakeSwitchSentinel(t, &master)
				local, peer := net.Pipe()
				var dials atomic.Int32
				entered := make(chan struct{})
				release := make(chan struct{})
				client := redis.NewFailoverClient(&redis.FailoverOptions{
					MasterName: "mymaster", SentinelAddrs: []string{sentinel.addr},
					Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
					SentinelDialer: (&net.Dialer{}).DialContext,
					Dialer: func(ctx context.Context, _, _ string) (net.Conn, error) {
						if dials.Add(1) != 1 {
							return nil, errors.New("unexpected reconnect")
						}
						close(entered)
						if stage == "dial" || stage == "late connection" {
							select {
							case <-ctx.Done():
							case <-release:
								return nil, errors.New("test released dial")
							}
							if stage == "dial" {
								return nil, ctx.Err()
							}
						}
						return local, nil
					},
				})
				defer client.Close()
				ps := client.Subscribe(context.Background())
				defer ps.Close()
				// Always release the dial and the handshake before waiting for
				// the subscription lock, even on a failing implementation.
				defer local.Close()
				defer peer.Close()
				defer close(release)

				subscribe := make(chan error, 1)
				go func() { subscribe <- ps.Subscribe(context.Background(), "ch") }()
				waitForSentinelEvent(t, entered, "no data connection dial")
				if stage == "hello" || stage == "subscribe" {
					_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
					if args, err := readCommand(bufio.NewReader(peer)); err != nil || len(args) == 0 || args[0] != "hello" {
						t.Fatalf("waiting for HELLO: %v, %v", args, err)
					}
				}

				var wantUntracked uint32
				if stage == "subscribe" {
					// Let HELLO finish and read only the first byte of SUBSCRIBE.
					// net.Pipe blocks the writer until we consume the rest.
					if _, err := io.WriteString(peer, "%0\r\n"); err != nil {
						t.Fatal(err)
					}
					if _, err := peer.Read(make([]byte, 1)); err != nil {
						t.Fatal(err)
					}
					wantUntracked = 1
				}
				closeOwner := ps.Close
				if owner == "client" {
					closeOwner = client.Close
				}
				closed := make(chan error, 1)
				go func() { closed <- closeOwner() }()
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("Close waited behind initialization")
				}
				select {
				case err := <-subscribe:
					if err == nil || (stage != "subscribe" && err != redis.ErrClosed) {
						t.Fatalf("unexpected Subscribe result after Close: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("Subscribe still blocked after Close")
				}
				if stage != "dial" {
					_ = peer.SetReadDeadline(time.Now().Add(time.Second))
					if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
						t.Errorf("peer read after Close: %v, want EOF", err)
					}
				}
				if s := client.PoolStats().PubSubStats; s.Active != 0 || s.Untracked != wantUntracked {
					t.Errorf("stats = %+v, want Active=0 Untracked=%d", s, wantUntracked)
				}
				if got := dials.Load(); got != 1 {
					t.Errorf("dials = %d, want 1", got)
				}
				if _, err := ps.Receive(context.Background()); err != redis.ErrClosed {
					t.Errorf("Receive after Close returned %v, want ErrClosed", err)
				}
			})
		}
	}
}

// On a cold client the first PubSub dial can be waiting on a private
// Sentinel probe. Discovery holds failover.mu until that probe returns.
func TestSentinelPubSubCloseDuringDiscovery(t *testing.T) {
	for _, stage := range []string{"dial", "hello", "get-master-addr-by-name", "replicas", "sentinels", "listener"} {
		t.Run(stage, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			local, peer := net.Pipe()
			listener, listenerPeer := net.Pipe()
			var dials atomic.Int32
			client := redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName: "mymaster", SentinelAddrs: []string{"sentinel.test:26379"},
				Protocol: 2, DisableIdentity: true, ReplicaOnly: stage == "replicas",
				ReadTimeout: -1, WriteTimeout: -1, DialTimeout: -1, MaxRetries: -1, DialerRetries: 1,
				SentinelDialer: func(ctx context.Context, _, _ string) (net.Conn, error) {
					switch dials.Add(1) {
					case 1:
						close(entered)
						if stage == "dial" {
							select {
							case <-ctx.Done():
								return nil, ctx.Err()
							case <-release:
								return nil, errors.New("released")
							}
						}
						return local, nil
					case 2:
						if stage == "listener" {
							return listener, nil
						}
					}
					return nil, errors.New("unexpected Sentinel dial")
				},
				Dialer: func(context.Context, string, string) (net.Conn, error) {
					return nil, errors.New("unexpected data dial")
				},
			})
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			ps := client.Subscribe(ctx)
			defer ps.Close()
			defer cancel()
			defer close(release)
			defer peer.Close()
			defer local.Close()
			defer listenerPeer.Close()
			defer listener.Close()

			done := make(chan error, 1)
			go func() { done <- ps.Subscribe(ctx, "ch") }()
			waitForSentinelEvent(t, entered, "no Sentinel dial")
			read := func(conn net.Conn, want string) {
				t.Helper()
				_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
				args, err := readCommand(bufio.NewReader(conn))
				if len(args) > 1 && args[0] == "sentinel" {
					args = args[1:]
				}
				if err != nil || len(args) == 0 || args[0] != want {
					t.Fatalf("waiting for %s: %v, %v", want, args, err)
				}
				_ = conn.SetDeadline(time.Time{})
			}
			if stage != "dial" {
				read(peer, "hello")
			}
			if stage != "dial" && stage != "hello" {
				if _, err := io.WriteString(peer, "%0\r\n"); err != nil {
					t.Fatal(err)
				}
				if stage == "replicas" {
					read(peer, "replicas")
				} else {
					read(peer, "get-master-addr-by-name")
				}
			}
			if stage == "sentinels" || stage == "listener" {
				if _, err := io.WriteString(peer, "*2\r\n+old.test\r\n+6379\r\n"); err != nil {
					t.Fatal(err)
				}
				read(peer, "sentinels")
			}
			if stage == "listener" {
				if _, err := io.WriteString(peer, "*0\r\n"); err != nil {
					t.Fatal(err)
				}
				read(listenerPeer, "hello")
			}
			closed := make(chan error, 1)
			go func() { closed <- client.Close() }()
			for _, result := range []struct {
				done chan error
				want error
			}{{closed, nil}, {done, redis.ErrClosed}} {
				select {
				case err := <-result.done:
					if err != result.want {
						t.Fatalf("got %v, want %v", err, result.want)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("Close or Subscribe still waiting on discovery")
				}
			}
		})
	}
}
