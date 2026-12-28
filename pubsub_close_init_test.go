package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/auth"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type blockedPubSubCredentials struct {
	entered chan struct{}
	release chan struct{}
	active  atomic.Int32
}

func (p *blockedPubSubCredentials) Subscribe(auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	p.active.Add(1)
	close(p.entered)
	<-p.release
	var once sync.Once
	return auth.NewBasicCredentials("", ""), func() error {
		once.Do(func() { p.active.Add(-1) })
		return nil
	}, nil
}

func TestClientCloseDuringPubSubInitialization(t *testing.T) {
	provider := &blockedPubSubCredentials{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(provider.release) }) }

	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	serverDone := make(chan error, 1)
	go func() {
		rd := proto.NewReader(serverConn)
		for {
			cmd, err := rd.ReadSlice()
			if err != nil {
				serverDone <- err
				return
			}
			// Only HELLO needs a reply: Subscribe writes without reading.
			if cmd[0] == "hello" {
				if _, err := io.WriteString(serverConn, "%0\r\n"); err != nil {
					serverDone <- err
					return
				}
			}
		}
	}()

	client := NewClient(&Options{
		Dialer:                       func(context.Context, string, string) (net.Conn, error) { return clientConn, nil },
		Protocol:                     3,
		DisableIdentity:              true,
		StreamingCredentialsProvider: provider,
		MaintNotificationsConfig:     &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	defer client.Close()
	ps := client.pubSub()
	defer ps.Close()
	// Unblock initialization before cleanup tries to acquire the PubSub mutex,
	// including when a timeout causes this test to exit early.
	defer release()
	subscribeDone := make(chan error, 1)
	go func() { subscribeDone <- ps.Subscribe(context.Background(), "test") }()

	select {
	case <-provider.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("PubSub initialization did not reach credential acquisition")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	release()
	select {
	case err := <-subscribeDone:
		if !errors.Is(err, pool.ErrClosed) {
			t.Errorf("Subscribe error = %v, want pool.ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PubSub initialization did not settle")
	}
	if got := provider.active.Load(); got != 0 {
		t.Errorf("active credential subscriptions = %d, want 0", got)
	}
	if got := client.pubSubPool.Stats().Active; got != 0 {
		t.Errorf("active PubSub connections = %d, want 0", got)
	}
	select {
	case err := <-serverDone:
		if !errors.Is(err, io.EOF) {
			t.Errorf("server read error = %v, want EOF", err)
		}
	case <-time.After(time.Second):
		t.Error("PubSub transport remains open after Close and initialization settled")
	}
}

// An individual Close must interrupt only its own HELLO. A sibling can be
// waiting on the exact same endpoint, or already subscribed there.
func TestPubSubClosePreservesSiblings(t *testing.T) {
	var conns [3]net.Conn
	var peers [3]net.Conn
	var next atomic.Int32
	for i := range conns {
		conns[i], peers[i] = net.Pipe()
	}
	client := NewClient(&Options{
		Protocol: 2, DisableIdentity: true, ReadTimeout: -1, WriteTimeout: -1,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			i := next.Add(1) - 1
			if i >= int32(len(conns)) {
				return nil, errors.New("unexpected extra dial")
			}
			return conns[i], nil
		},
	})
	defer client.Close()
	ctx := context.Background()
	active, pending, target := client.Subscribe(ctx), client.Subscribe(ctx), client.Subscribe(ctx)
	defer active.Close()
	defer pending.Close()
	defer target.Close()
	defer func() {
		for i := range peers {
			_ = peers[i].Close()
			_ = conns[i].Close()
		}
	}()
	start := func(ps *PubSub, peer net.Conn) <-chan error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- ps.Subscribe(ctx, "ch") }()
		_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
		if args, err := proto.NewReader(peer).ReadSlice(); err != nil || len(args) == 0 || args[0] != "hello" {
			t.Fatalf("waiting for HELLO: %v, %v", args, err)
		}
		return done
	}
	finish := func(peer net.Conn, done <-chan error) {
		t.Helper()
		if _, err := io.WriteString(peer, "%0\r\n"); err != nil {
			t.Fatal(err)
		}
		if args, err := proto.NewReader(peer).ReadSlice(); err != nil || len(args) == 0 || args[0] != "subscribe" {
			t.Fatalf("waiting for SUBSCRIBE: %v, %v", args, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	finish(peers[0], start(active, peers[0]))
	pendingDone := start(pending, peers[1])
	targetDone := start(target, peers[2])
	closed := make(chan error, 1)
	go func() { closed <- target.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked behind HELLO")
	}
	if err := <-targetDone; err != pool.ErrClosed {
		t.Errorf("Subscribe returned %v, want ErrClosed", err)
	}
	if err := target.Close(); err != pool.ErrClosed {
		t.Errorf("repeated Close returned %v, want ErrClosed", err)
	}
	finish(peers[1], pendingDone)
	if s := client.pubSubPool.Stats(); *s != (pool.PubSubStats{Created: 3, Active: 2}) {
		t.Fatalf("stats after closing one pending subscription: %+v", s)
	}
	for i, ps := range []*PubSub{active, pending} {
		go func() { closed <- ps.Ping(ctx) }()
		if args, err := proto.NewReader(peers[i]).ReadSlice(); err != nil || len(args) == 0 || args[0] != "ping" {
			t.Fatalf("sibling %d did not keep its connection: %v, %v", i, args, err)
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	}
}

// Close the leader while a second PubSub still needs its discovery reply.
// The last waiter owns cancellation of the shared Sentinel probe.
func TestSentinelPubSubCloseKeepsSharedLookup(t *testing.T) {
	var queries atomic.Int32
	entered, joined := make(chan struct{}), make(chan struct{}, 1)
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	f := &sentinelFailover{
		sentinelAddrs: []string{"sentinel.test:26379"},
		opt: &FailoverOptions{
			MasterName: "mymaster", Protocol: 2, DisableIdentity: true,
			Dialer: helloRespondingDialer,
			SentinelDialer: func(context.Context, string, string) (net.Conn, error) {
				local, peer := net.Pipe()
				go serveHeldMasterAddr(peer, "master.test:6379", &queries, entered, release)
				return local, nil
			},
		},
	}
	defer f.Close()
	f.masterAddrFlight.onWaiter = func() { joined <- struct{}{} }
	opt := f.opt.clientOptions()
	opt.Dialer = masterReplicaDialer(f, opt)
	client := NewClient(opt)
	defer client.Close()
	ctx := context.Background()
	first, second := client.Subscribe(ctx), client.Subscribe(ctx)
	defer first.Close()
	defer second.Close()
	defer resume()
	done, sibling := make(chan error, 1), make(chan error, 1)
	go func() { done <- first.Subscribe(ctx, "first") }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no initial Sentinel lookup")
	}
	go func() { sibling <- second.Subscribe(ctx, "second") }()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("sibling did not share the lookup")
	}
	closed := make(chan error, 1)
	go func() { closed <- first.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close waited for the sibling's lookup")
	}
	if err := <-done; err != pool.ErrClosed {
		t.Fatalf("first Subscribe returned %v, want ErrClosed", err)
	}
	resume()
	if err := <-sibling; err != nil || queries.Load() != 2 {
		t.Fatalf("sibling Subscribe returned %v, lookups = %d, want one shared probe and one confirmation", err, queries.Load())
	}
}
