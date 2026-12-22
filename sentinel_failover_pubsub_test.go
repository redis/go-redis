package redis_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestSentinelFailoverMovesPubSubOffDemotedMaster checks that a +switch-master
// event moves a PubSub off the old master. The old master stops answering but
// keeps its sockets open, as a host that vanished does, so the PubSub's read
// never fails on its own.
func TestSentinelFailoverMovesPubSubOffDemotedMaster(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)

	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
	})
	defer client.Close()

	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-oldMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the old master never saw SUBSCRIBE")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}

	// Fail over: the old master freezes and the sentinel announces the new one.
	oldMaster.freeze()
	masterAddr.Store(newMaster.addr)
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)

	// A long-lived subscriber retries a failed read, and the PubSub reconnects.
	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub is still on the demoted master 5s after +switch-master")
	}
}

// TestSentinelFailoverRejectsPubSubDialOverlappingSwitch checks a PubSub
// reconnect that resolves the old master, is held in its dial while
// +switch-master is handled, and finishes after the switch closed the pubsub
// pool's connections to the old master. The PubSub must still end up on the
// new master.
func TestSentinelFailoverRejectsPubSubDialOverlappingSwitch(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)

	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	// Once armed, the next dial to the old master is held until release.
	var armed atomic.Bool
	held := make(chan struct{})
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == oldMaster.addr && armed.CompareAndSwap(true, false) {
				close(held)
				<-released
			}
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	defer client.Close()

	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	defer pubsub.Close()
	// The held redial keeps PubSub.mu, which pubsub.Close needs, so let it go
	// first on every exit path.
	defer release()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-oldMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the old master never saw SUBSCRIBE")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}

	// A long-lived subscriber retries a failed read, and the PubSub reconnects.
	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Break the subscription while the old master is still current: the
	// PubSub resolves the old master and its dial is held.
	armed.Store(true)
	oldMaster.dropConns()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub never redialed the old master")
	}

	// Fail over. The Ping dials through the failover's master switch, so once
	// it returns the switch and its pool cleanup have finished.
	masterAddr.Store(newMaster.addr)
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		t.Fatalf("ping after +switch-master: %v", err)
	}

	// The held dial now completes to the old master.
	release()
	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub is still on the demoted master 5s after its overlapping dial finished")
	}
}

// TestSentinelFailoverInterruptsPubSubHandshake checks PubSub reconnects that
// reach the old master after it froze, so their handshake gets no reply. With
// ReadTimeout -1 nothing else ends that handshake: the master switch must
// close the connection whether it happens during the handshake or the dial
// resolved the old master before the switch and connects after it.
func TestSentinelFailoverInterruptsPubSubHandshake(t *testing.T) {
	for _, tc := range []string{"switch during handshake", "dial overlapping switch"} {
		t.Run(tc, func(t *testing.T) {
			oldMaster := newFakePubSubMaster(t)
			newMaster := newFakePubSubMaster(t)

			var masterAddr atomic.Value
			masterAddr.Store(oldMaster.addr)
			sentinel := newFakeSwitchSentinel(t, &masterAddr)

			// Once armed, the next dial to the old master is held until release.
			var armed atomic.Bool
			held := make(chan struct{})
			released := make(chan struct{})
			release := sync.OnceFunc(func() { close(released) })
			client := redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName:      "mymaster",
				SentinelAddrs:   []string{sentinel.addr},
				Protocol:        2,
				DisableIdentity: true,
				ReadTimeout:     -1,
				Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if addr == oldMaster.addr && armed.CompareAndSwap(true, false) {
						close(held)
						<-released
					}
					var d net.Dialer
					return d.DialContext(ctx, network, addr)
				},
			})
			defer client.Close()

			ctx := context.Background()
			pubsub := client.Subscribe(ctx, "ch")
			defer pubsub.Close()
			// The held dial, or a handshake stuck on the frozen master, keeps
			// PubSub.mu, which pubsub.Close needs: free both first on every
			// exit path.
			defer release()
			defer oldMaster.dropConns()
			if _, err := pubsub.Receive(ctx); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			select {
			case <-oldMaster.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the old master never saw SUBSCRIBE")
			}
			select {
			case <-sentinel.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the client never subscribed to +switch-master")
			}

			// A long-lived subscriber retries a failed read, and the PubSub reconnects.
			go func() {
				for {
					if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()

			switch tc {
			case "switch during handshake":
				// The old master freezes; the PubSub redials it and waits for
				// its handshake reply when the switch arrives.
				oldMaster.freeze()
				oldMaster.dropConns()
				select {
				case <-oldMaster.stalled:
				case <-time.After(5 * time.Second):
					t.Fatal("the PubSub never redialed the frozen master")
				}
				masterAddr.Store(newMaster.addr)
				sentinel.switchMaster(oldMaster.addr, newMaster.addr)
			case "dial overlapping switch":
				// The PubSub resolves the old master and its dial is held
				// across the switch; the old master freezes before the dial
				// connects.
				armed.Store(true)
				oldMaster.dropConns()
				select {
				case <-held:
				case <-time.After(5 * time.Second):
					t.Fatal("the PubSub never redialed the old master")
				}
				masterAddr.Store(newMaster.addr)
				sentinel.switchMaster(oldMaster.addr, newMaster.addr)
				// The Ping dials through the failover's master switch, so once
				// it returns the switch and its pool cleanup have finished.
				pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := client.Ping(pingCtx).Err(); err != nil {
					t.Fatalf("ping after +switch-master: %v", err)
				}
				oldMaster.freeze()
				release()
			}

			select {
			case <-newMaster.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the PubSub is still in its handshake with the demoted master 5s after +switch-master")
			}
		})
	}
}

// TestSentinelFailoverPubSubInterleavings runs a failover against a
// subscribed PubSub many times, with the steps at random offsets and random
// delays in dials and Sentinel lookups, so the switch lands at different
// points of a reconnect: during the lookup, the dial, the handshake or the
// resubscribe. The old master may freeze, the subscription may break before
// or after the switch, and the PubSub may be closed at any point. Each run
// must end with the PubSub on the new master, or closed, and Close must
// return. ReadTimeout is -1, so a connection left on the frozen old master
// hangs instead of timing out.
func TestSentinelFailoverPubSubInterleavings(t *testing.T) {
	runs := 150
	if testing.Short() {
		runs = 30
	}
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(uint64(seed), 0))
	for i := range runs {
		runSeed := rng.Uint64()
		if !t.Run(fmt.Sprint(i), func(t *testing.T) { failoverInterleaving(t, runSeed) }) {
			t.Fatalf("run %d failed (seed %d)", i, runSeed)
		}
	}
}

func failoverInterleaving(t *testing.T, seed uint64) {
	var rngMu sync.Mutex
	rng := rand.New(rand.NewPCG(seed, 1))
	jitter := func(max time.Duration) time.Duration {
		rngMu.Lock()
		defer rngMu.Unlock()
		return time.Duration(rng.Int64N(int64(max)))
	}
	chance := func() bool { return jitter(2) == 1 }

	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)
	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     -1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			time.Sleep(jitter(2 * time.Millisecond))
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	closeAll := func() {
		// A connection still on the frozen old master would keep these from
		// returning; give them a bound so a failure does not hang the package.
		done := make(chan struct{})
		go func() {
			_ = pubsub.Close()
			_ = client.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Close did not return within 5s")
			oldMaster.dropConns()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("Close did not return after the old master dropped its connections")
			}
		}
	}
	defer closeAll()

	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-oldMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the old master never saw SUBSCRIBE")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}
	delay := func() time.Duration { return jitter(2 * time.Millisecond) }
	sentinel.lookupDelay.Store(&delay)

	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	// The subscription breaks before the switch, after it, or never: when it
	// never breaks and the old master stays up, only the switch's walk moves
	// the PubSub.
	freeze := chance()
	breakAt := []string{"never", "before switch", "after switch"}[jitter(3)]
	closeEarly := jitter(4) == 0
	var steps sync.WaitGroup
	step := func(fn func()) {
		steps.Add(1)
		after := jitter(3 * time.Millisecond)
		go func() {
			defer steps.Done()
			time.Sleep(after)
			fn()
		}()
	}
	if freeze {
		step(oldMaster.freeze)
	}
	step(func() {
		if breakAt == "before switch" {
			oldMaster.dropSubscribers()
			time.Sleep(jitter(4 * time.Millisecond))
		}
		masterAddr.Store(newMaster.addr)
		sentinel.switchMaster(oldMaster.addr, newMaster.addr)
		if breakAt == "after switch" {
			oldMaster.dropSubscribers()
		}
	})
	if breakAt != "never" {
		step(oldMaster.dropSubscribers)
	}
	// An early Close can wait on PubSub.mu behind a stuck reconnect, so it is
	// not a step: closeAll bounds the wait for it.
	if closeEarly {
		go func() {
			time.Sleep(jitter(3 * time.Millisecond))
			_ = pubsub.Close()
		}()
	}
	steps.Wait()

	if closeEarly {
		return
	}
	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatalf("not on the new master 5s after +switch-master (freeze=%v break=%s)", freeze, breakAt)
	}
}

// TestSentinelFailoverSwitchDuringInitKeepsSubscriber checks a switch whose
// walk closes a PubSub reconnect while its initialization is outside a
// blocking read (here, fetching credentials). Initialization then fails with
// pool.ErrClosed, which must not reach the PubSub as redis.ErrClosed: that
// makes ReceiveMessage loops stop and Channel() close for good, although
// nobody closed the PubSub.
func TestSentinelFailoverSwitchDuringInitKeepsSubscriber(t *testing.T) {
	for _, mode := range []string{"receive", "channel"} {
		t.Run(mode, func(t *testing.T) {
			oldMaster := newFakePubSubMaster(t)
			newMaster := newFakePubSubMaster(t)
			var masterAddr atomic.Value
			masterAddr.Store(oldMaster.addr)
			sentinel := newFakeSwitchSentinel(t, &masterAddr)

			var armed, failNext atomic.Bool
			entered := make(chan struct{}, 1)
			released := make(chan struct{})
			release := sync.OnceFunc(func() { close(released) })
			client := redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName:      "mymaster",
				SentinelAddrs:   []string{sentinel.addr},
				Protocol:        2,
				DisableIdentity: true,
				ReadTimeout:     -1,
				// The reconnect inside releaseConn drops its error; fail it
				// once, so the next dial runs where ReceiveMessage and
				// Channel() see its error.
				Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if failNext.CompareAndSwap(true, false) {
						return nil, errors.New("injected dial failure")
					}
					var d net.Dialer
					return d.DialContext(ctx, network, addr)
				},
				CredentialsProviderContext: func(ctx context.Context) (string, string, error) {
					if armed.CompareAndSwap(true, false) {
						entered <- struct{}{}
						<-released
					}
					return "", "", nil
				},
			})
			defer client.Close()
			ctx := context.Background()
			pubsub := client.Subscribe(ctx, "ch")
			defer pubsub.Close()
			defer release()
			if _, err := pubsub.Receive(ctx); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			select {
			case <-oldMaster.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the old master never saw SUBSCRIBE")
			}
			select {
			case <-sentinel.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the client never subscribed to +switch-master")
			}

			stopped := make(chan string, 1)
			if mode == "channel" {
				ch := pubsub.Channel()
				go func() {
					for range ch {
					}
					stopped <- "Channel() was closed"
				}()
			} else {
				go func() {
					for {
						_, err := pubsub.ReceiveMessage(ctx)
						if errors.Is(err, redis.ErrClosed) {
							stopped <- "ReceiveMessage: " + err.Error()
							return
						}
						if err != nil {
							time.Sleep(10 * time.Millisecond)
						}
					}
				}()
			}

			armed.Store(true)
			failNext.Store(true)
			oldMaster.dropSubscribers()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the reconnect never reached initialization")
			}
			masterAddr.Store(newMaster.addr)
			sentinel.switchMaster(oldMaster.addr, newMaster.addr)
			select {
			case <-oldMaster.hangups:
			case <-time.After(5 * time.Second):
				t.Fatal("the switch never closed the reconnect's connection")
			}
			release()

			select {
			case why := <-stopped:
				t.Fatalf("the subscriber stopped although nobody closed the PubSub: %s", why)
			case <-newMaster.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the PubSub neither stopped nor reached the new master within 5s")
			}
		})
	}
}

// TestSentinelPubSubDialJoiningStaleLookupFollowsSwitch checks a PubSub dial
// that joins a master lookup another dial started before +switch-master was
// handled. The shared lookup answers with the old master; the joining dial
// must judge that answer by the master when the lookup started, not when it
// joined, or it switches the client back to the old master.
func TestSentinelPubSubDialJoiningStaleLookupFollowsSwitch(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)
	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     -1,
	})
	defer client.Close()
	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	defer pubsub.Close()
	hold := sentinel.holdNextLookup()
	defer hold.release()
	defer oldMaster.dropConns()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-oldMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the old master never saw SUBSCRIBE")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}

	// A Ping dials with an empty main pool; its lookup answers with the old
	// master and is held.
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = client.Ping(pctx).Err()
	}()
	defer func() { <-pingDone }()
	select {
	case <-hold.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the Ping never looked up the master")
	}

	// The old master freezes and the switch is handled; its walk closes the
	// PubSub's connection.
	oldMaster.freeze()
	masterAddr.Store(newMaster.addr)
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	select {
	case <-oldMaster.hangups:
	case <-time.After(5 * time.Second):
		t.Fatal("the switch never closed the PubSub's connection")
	}
	// The PubSub redials and joins the held lookup.
	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	time.Sleep(300 * time.Millisecond)
	hold.release()

	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub is not on the new master 5s after joining a stale lookup")
	}
}

// TestSentinelPubSubDialLookupAcrossSwitches checks a PubSub dial whose
// lookup is in flight while switches are handled, with A the master when it
// started and Sentinel reporting C by the time it returns. Whether the lookup
// answers C while only A->B was announced, or B after A->B and B->C, the
// PubSub ends up on C. B is frozen in both cases, so ending up there hangs.
func TestSentinelPubSubDialLookupAcrossSwitches(t *testing.T) {
	for _, tc := range []string{"newer answer", "answer between switches"} {
		t.Run(tc, func(t *testing.T) {
			a := newFakePubSubMaster(t)
			b := newFakePubSubMaster(t)
			c := newFakePubSubMaster(t)
			var masterAddr atomic.Value
			masterAddr.Store(a.addr)
			sentinel := newFakeSwitchSentinel(t, &masterAddr)

			client := redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName:      "mymaster",
				SentinelAddrs:   []string{sentinel.addr},
				Protocol:        2,
				DisableIdentity: true,
				ReadTimeout:     -1,
			})
			defer client.Close()
			ctx := context.Background()
			pubsub := client.Subscribe(ctx, "ch")
			defer pubsub.Close()
			defer b.dropConns()
			if _, err := pubsub.Receive(ctx); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			select {
			case <-a.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("A never saw SUBSCRIBE")
			}
			select {
			case <-sentinel.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the client never subscribed to +switch-master")
			}
			// An idle main-pool connection to A: the A->B switch closes it,
			// which tells the test that switch has been handled.
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := client.Ping(pingCtx).Err(); err != nil {
				t.Fatalf("ping: %v", err)
			}
			go func() {
				for {
					if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()

			b.freeze()
			answer := c.addr
			if tc == "answer between switches" {
				answer = b.addr
			}
			masterAddr.Store(answer)
			hold := sentinel.holdNextLookup()
			defer hold.release()
			a.dropSubscribers() // the PubSub redials; its lookup is held
			select {
			case <-hold.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the PubSub never looked up the master")
			}
			masterAddr.Store(c.addr)
			sentinel.switchMaster(a.addr, b.addr)
			select {
			case <-a.hangups:
			case <-time.After(5 * time.Second):
				t.Fatal("the A->B switch was never handled")
			}
			if tc == "answer between switches" {
				sentinel.switchMaster(b.addr, c.addr)
				// Nothing on B to close; give the client time to handle it.
				time.Sleep(200 * time.Millisecond)
			}
			hold.release()

			select {
			case <-c.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("the PubSub is not on C 5s after its lookup returned")
			}
		})
	}
}

// TestSentinelReplicaOnlyPubSubSurvivesSwitch checks that a ReplicaOnly
// client's PubSub, on a replica that a failover between two other nodes does
// not touch, keeps its connection: the walk that moves PubSubs off the old
// master is for master clients only.
func TestSentinelReplicaOnlyPubSubSurvivesSwitch(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)
	replica := newFakePubSubMaster(t)
	sentinel := newFakeReplicaSentinel(t, oldMaster.addr, replica.addr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		ReplicaOnly:     true,
		Protocol:        2,
		DisableIdentity: true,
	})
	defer client.Close()
	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-replica.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub is not on the replica")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}
	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	select {
	case <-replica.hangups:
		t.Fatal("the switch closed the PubSub's connection to a replica it did not touch")
	case <-time.After(2 * time.Second):
	}
}

// TestSentinelReplicaOnlyPubSubDialOverlappingSwitch checks that a
// ReplicaOnly PubSub dial to a replica is kept when a master switch lands
// while it dials: the replica is not the old master.
func TestSentinelReplicaOnlyPubSubDialOverlappingSwitch(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)
	replica := newFakePubSubMaster(t)
	sentinel := newFakeReplicaSentinel(t, oldMaster.addr, replica.addr)

	var armed atomic.Bool
	held := make(chan struct{})
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		ReplicaOnly:     true,
		Protocol:        2,
		DisableIdentity: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == replica.addr && armed.CompareAndSwap(true, false) {
				close(held)
				<-released
			}
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	defer client.Close()
	ctx := context.Background()
	// The first PubSub subscribes the failover to +switch-master.
	first := client.Subscribe(ctx, "warmup")
	defer first.Close()
	if _, err := first.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}

	// A ReplicaOnly client learns the master only from +switch-master, so
	// the first switch sets it and the second, during the dial, moves it.
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	time.Sleep(200 * time.Millisecond)

	pubsub := client.Subscribe(ctx)
	defer pubsub.Close()
	defer release()
	armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- pubsub.Subscribe(ctx, "ch") }()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub never dialed the replica")
	}
	sentinel.switchMaster(newMaster.addr, oldMaster.addr)
	// The client handles the switch on its own goroutine; give it time.
	time.Sleep(200 * time.Millisecond)
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Subscribe on the replica across a master switch: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Subscribe did not return")
	}
}

// fakeReplicaSentinel answers the master and one replica, and publishes
// +switch-master.
type fakeReplicaSentinel struct {
	addr       string
	replica    string
	subscribed chan struct{}

	mu     sync.Mutex
	master string
	subs   []net.Conn
}

func newFakeReplicaSentinel(t *testing.T, master, replica string) *fakeReplicaSentinel {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fakeReplicaSentinel{
		addr:       ln.Addr().String(),
		replica:    replica,
		master:     master,
		subscribed: make(chan struct{}, 16),
	}
	var connsMu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		ln.Close()
		connsMu.Lock()
		defer connsMu.Unlock()
		for _, conn := range conns {
			conn.Close()
		}
	})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			conns = append(conns, conn)
			connsMu.Unlock()
			go s.serve(conn)
		}
	}()
	return s
}

func respBulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

func (s *fakeReplicaSentinel) serve(conn net.Conn) {
	rd := bufio.NewReader(conn)
	for {
		args, err := readCommand(rd)
		if err != nil {
			return
		}
		var reply string
		cmd := strings.ToLower(args[0])
		switch {
		case cmd == "sentinel" && len(args) == 3 && strings.EqualFold(args[1], "get-master-addr-by-name"):
			s.mu.Lock()
			host, port, _ := net.SplitHostPort(s.master)
			s.mu.Unlock()
			reply = "*2\r\n" + respBulk(host) + respBulk(port)
		case cmd == "sentinel" && len(args) == 3 &&
			(strings.EqualFold(args[1], "replicas") || strings.EqualFold(args[1], "slaves")):
			host, port, _ := net.SplitHostPort(s.replica)
			kv := []string{"name", s.replica, "ip", host, "port", port, "flags", "slave", "master-link-status", "ok"}
			reply = fmt.Sprintf("*1\r\n*%d\r\n", len(kv))
			for _, x := range kv {
				reply += respBulk(x)
			}
		case cmd == "sentinel":
			reply = "*0\r\n"
		case cmd == "hello":
			reply = "-ERR unknown command 'hello'\r\n"
		case cmd == "subscribe":
			for i, ch := range args[1:] {
				reply += fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, i+1)
			}
		case cmd == "ping":
			reply = "+PONG\r\n"
		default:
			reply = "+OK\r\n"
		}
		s.mu.Lock()
		_, err = conn.Write([]byte(reply))
		if err == nil && cmd == "subscribe" {
			s.subs = append(s.subs, conn)
			s.subscribed <- struct{}{}
		}
		s.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// switchMaster makes newAddr the master and publishes +switch-master.
func (s *fakeReplicaSentinel) switchMaster(oldAddr, newAddr string) {
	oldHost, oldPort, _ := net.SplitHostPort(oldAddr)
	newHost, newPort, _ := net.SplitHostPort(newAddr)
	payload := strings.Join([]string{"mymaster", oldHost, oldPort, newHost, newPort}, " ")
	msg := "*3\r\n" + respBulk("message") + respBulk("+switch-master") + respBulk(payload)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.master = newAddr
	for _, conn := range s.subs {
		_, _ = conn.Write([]byte(msg))
	}
}

type fakePubSubMaster struct {
	addr       string
	subscribed chan struct{}
	// stalled gets a value for each command the master reads while frozen.
	stalled chan struct{}
	// hangups gets a value for each connection the client closes.
	hangups chan struct{}
	frozen  atomic.Bool

	mu          sync.Mutex
	conns       []net.Conn
	subscribers []net.Conn
	dropped     map[net.Conn]bool
}

func newFakePubSubMaster(t *testing.T) *fakePubSubMaster {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	m := &fakePubSubMaster{
		addr:       ln.Addr().String(),
		subscribed: make(chan struct{}, 16),
		stalled:    make(chan struct{}, 16),
		hangups:    make(chan struct{}, 16),
		dropped:    make(map[net.Conn]bool),
	}
	t.Cleanup(func() {
		ln.Close()
		m.dropConns()
	})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			m.mu.Lock()
			m.conns = append(m.conns, conn)
			m.mu.Unlock()
			go m.serve(conn)
		}
	}()
	return m
}

// dropConns closes the master's open connections; it keeps accepting new ones.
func (m *fakePubSubMaster) dropConns() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, conn := range m.conns {
		m.dropped[conn] = true
		conn.Close()
	}
	m.conns = nil
}

// dropSubscribers closes the master's subscribed connections only.
func (m *fakePubSubMaster) dropSubscribers() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, conn := range m.subscribers {
		m.dropped[conn] = true
		conn.Close()
	}
	m.subscribers = nil
}

// freeze makes the master stop answering without closing its connections.
func (m *fakePubSubMaster) freeze() { m.frozen.Store(true) }

func (m *fakePubSubMaster) serve(conn net.Conn) {
	rd := bufio.NewReader(conn)
	subscribed := false
	for {
		args, err := readCommand(rd)
		if err != nil {
			m.mu.Lock()
			byUs := m.dropped[conn]
			m.mu.Unlock()
			if !byUs {
				select {
				case m.hangups <- struct{}{}:
				default:
				}
			}
			return
		}
		if m.frozen.Load() {
			select {
			case m.stalled <- struct{}{}:
			default:
			}
			continue
		}
		var reply string
		switch strings.ToLower(args[0]) {
		case "hello":
			reply = "-ERR unknown command 'hello'\r\n"
		case "subscribe":
			subscribed = true
			for i, ch := range args[1:] {
				reply += fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, i+1)
			}
			m.mu.Lock()
			m.subscribers = append(m.subscribers, conn)
			m.mu.Unlock()
			m.subscribed <- struct{}{}
		case "ping":
			reply = "+PONG\r\n"
			if subscribed {
				reply = "*2\r\n$4\r\npong\r\n$0\r\n\r\n"
			}
		default:
			reply = "+OK\r\n"
		}
		if _, err := conn.Write([]byte(reply)); err != nil {
			return
		}
	}
}

type fakeSwitchSentinel struct {
	addr       string
	subscribed chan struct{}
	// hold, once set, holds the next master lookup's reply until released.
	hold atomic.Pointer[lookupHold]
	// lookupDelay, if set, delays each master lookup's reply after the
	// answer is chosen.
	lookupDelay atomic.Pointer[func() time.Duration]

	mu   sync.Mutex
	subs []net.Conn
}

func newFakeSwitchSentinel(t *testing.T, masterAddr *atomic.Value) *fakeSwitchSentinel {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fakeSwitchSentinel{addr: ln.Addr().String(), subscribed: make(chan struct{}, 16)}
	var conns []net.Conn
	t.Cleanup(func() {
		ln.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, conn := range conns {
			conn.Close()
		}
	})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			conns = append(conns, conn)
			s.mu.Unlock()
			go s.serve(conn, masterAddr)
		}
	}()
	return s
}

func (s *fakeSwitchSentinel) serve(conn net.Conn, masterAddr *atomic.Value) {
	rd := bufio.NewReader(conn)
	subscribed := false
	for {
		args, err := readCommand(rd)
		if err != nil {
			return
		}
		var reply string
		switch {
		case len(args) == 3 && strings.EqualFold(args[0], "sentinel") &&
			strings.EqualFold(args[1], "get-master-addr-by-name"):
			host, port, _ := net.SplitHostPort(masterAddr.Load().(string))
			reply = fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(host), host, len(port), port)
			if h := s.hold.Swap(nil); h != nil {
				close(h.entered)
				<-h.released
			}
			if d := s.lookupDelay.Load(); d != nil {
				time.Sleep((*d)())
			}
		case strings.EqualFold(args[0], "hello"):
			reply = "-ERR unknown command 'hello'\r\n"
		case strings.EqualFold(args[0], "sentinel"):
			reply = "*0\r\n"
		case strings.EqualFold(args[0], "subscribe"):
			subscribed = true
			for i, ch := range args[1:] {
				reply += fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, i+1)
			}
		case strings.EqualFold(args[0], "ping"):
			reply = "+PONG\r\n"
			if subscribed {
				reply = "*2\r\n$4\r\npong\r\n$0\r\n\r\n"
			}
		default:
			reply = "+OK\r\n"
		}
		s.mu.Lock()
		_, err = conn.Write([]byte(reply))
		if err == nil && strings.EqualFold(args[0], "subscribe") {
			s.subs = append(s.subs, conn)
			s.subscribed <- struct{}{}
		}
		s.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// lookupHold holds a master lookup's reply, computed when the lookup arrives.
type lookupHold struct {
	entered  chan struct{}
	released chan struct{}
	release  func()
}

// holdNextLookup holds the reply to the next master lookup until release.
func (s *fakeSwitchSentinel) holdNextLookup() *lookupHold {
	released := make(chan struct{})
	h := &lookupHold{
		entered:  make(chan struct{}),
		released: released,
		release:  sync.OnceFunc(func() { close(released) }),
	}
	s.hold.Store(h)
	return h
}

// switchMaster publishes +switch-master to the sentinel's subscribers.
func (s *fakeSwitchSentinel) switchMaster(oldAddr, newAddr string) {
	oldHost, oldPort, _ := net.SplitHostPort(oldAddr)
	newHost, newPort, _ := net.SplitHostPort(newAddr)
	payload := strings.Join([]string{"mymaster", oldHost, oldPort, newHost, newPort}, " ")
	msg := fmt.Sprintf("*3\r\n$7\r\nmessage\r\n$14\r\n+switch-master\r\n$%d\r\n%s\r\n", len(payload), payload)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, conn := range s.subs {
		_, _ = conn.Write([]byte(msg))
	}
}

// TestSentinelFirstLookupFollowsPromotion verifies that the first subscription
// uses the selected Sentinel's current master after its listener is installed.
func TestSentinelFirstLookupFollowsPromotion(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)
	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)
	hold := sentinel.holdNextLookup()
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName: "mymaster", SentinelAddrs: []string{sentinel.addr},
		Protocol: 2, DisableIdentity: true,
	})
	defer client.Close()
	defer hold.release()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ps := client.Subscribe(ctx)
	defer ps.Close()
	done := make(chan error, 1)
	go func() { done <- ps.Subscribe(ctx, "ch") }()
	waitForSentinelEvent(t, hold.entered, "the first Sentinel lookup was not held")

	masterAddr.Store(newMaster.addr)
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	hold.release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-oldMaster.subscribed:
		t.Fatal("the first subscription was sent to the demoted master")
	case <-newMaster.subscribed:
	case <-ctx.Done():
		t.Fatal("the new master did not receive the first subscription")
	}
}

func TestSentinelFirstLookupCancelsMasterRecheck(t *testing.T) {
	master := newFakePubSubMaster(t)
	var addr atomic.Value
	addr.Store(master.addr)
	sentinel := newFakeSwitchSentinel(t, &addr)
	probe := sentinel.holdNextLookup()
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName: "mymaster", SentinelAddrs: []string{sentinel.addr},
		Protocol: 2, DisableIdentity: true, ReadTimeout: -1,
	})
	defer client.Close()
	defer probe.release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := client.Subscribe(ctx)
	defer first.Close()
	done := make(chan error, 1)
	go func() { done <- first.Subscribe(ctx, "first") }()
	waitForSentinelEvent(t, probe.entered, "the Sentinel probe was not held")
	recheck := sentinel.holdNextLookup()
	defer recheck.release()
	probe.release()
	waitForSentinelEvent(t, recheck.entered, "the post-subscription lookup was not held")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("first Subscribe = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first Subscribe did not acknowledge cancellation")
	}

	next, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	second := client.Subscribe(next)
	defer second.Close()
	if err := second.Subscribe(next, "second"); err != nil {
		t.Fatalf("second Subscribe could not make progress while the abandoned reply was held: %v", err)
	}
}

// TestSentinelPubSubDialKeepsDeadlineDuringLookup checks that a PubSub dial
// honors its own deadline while another caller's Sentinel lookup is in
// progress, as every other dial does: the lookup holds the failover's lock
// across Sentinel I/O, and the dial must not wait on it.
func TestSentinelPubSubDialKeepsDeadlineDuringLookup(t *testing.T) {
	master := newFakePubSubMaster(t)
	var masterAddr atomic.Value
	masterAddr.Store(master.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	// The first Sentinel dial is held until release.
	var first atomic.Bool
	held := make(chan struct{})
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		SentinelDialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if first.CompareAndSwap(false, true) {
				close(held)
				<-released
			}
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	defer client.Close()
	defer release()

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		_ = client.Ping(context.Background()).Err()
	}()
	defer func() { <-pingDone }()
	// The held lookup keeps the Ping from returning: release it before
	// waiting for the Ping on every exit path.
	defer release()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the first lookup never dialed the sentinel")
	}

	pubsub := client.Subscribe(context.Background())
	defer pubsub.Close()
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pubsub.Subscribe(ctx, "ch") }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Subscribe error = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Subscribe with a 20ms deadline still blocked after 1s behind another caller's lookup")
	}
}

// TestSentinelPubSubDialThatFindsNewMasterSucceeds checks a PubSub dial that
// is itself the first to learn of a failover: Sentinel already reports the
// new master, the +switch-master event has not arrived, and the dial's own
// lookup switches the master. The connection it made reaches the new master,
// so Subscribe must succeed rather than fail because the generation moved, and
// the switch must move the client's other connections off the old master.
func TestSentinelPubSubDialThatFindsNewMasterSucceeds(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)

	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping: %v", err)
	}

	// Sentinel moves to the new master without announcing it.
	masterAddr.Store(newMaster.addr)
	pubsub := client.Subscribe(ctx)
	defer pubsub.Close()
	if err := pubsub.Subscribe(ctx, "ch"); err != nil {
		t.Fatalf("Subscribe after an unannounced failover: %v", err)
	}
	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the new master never saw SUBSCRIBE")
	}
	select {
	case <-oldMaster.hangups:
	case <-time.After(5 * time.Second):
		t.Fatal("the switch never closed the Ping's connection to the old master")
	}
}

// TestSentinelPubSubDialWithStaleLookupFollowsSwitch checks a PubSub dial
// whose Sentinel lookup answered with the old master just before
// +switch-master was handled. The stale answer must not switch the client
// back to the old master, and the PubSub must end up on the new one.
func TestSentinelPubSubDialWithStaleLookupFollowsSwitch(t *testing.T) {
	oldMaster := newFakePubSubMaster(t)
	newMaster := newFakePubSubMaster(t)

	var masterAddr atomic.Value
	masterAddr.Store(oldMaster.addr)
	sentinel := newFakeSwitchSentinel(t, &masterAddr)

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     -1,
	})
	defer client.Close()

	ctx := context.Background()
	pubsub := client.Subscribe(ctx, "ch")
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case <-oldMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the old master never saw SUBSCRIBE")
	}
	select {
	case <-sentinel.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never subscribed to +switch-master")
	}
	// An idle main-pool connection to the old master: the switch closes it,
	// which tells the test the switch has been handled.
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		t.Fatalf("ping: %v", err)
	}

	go func() {
		for {
			if _, err := pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// The PubSub redials, and its lookup answers with the old master and is
	// held there.
	hold := sentinel.holdNextLookup()
	defer hold.release()
	defer oldMaster.dropConns()
	oldMaster.dropSubscribers()
	select {
	case <-hold.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub never looked up the master")
	}

	// The old master freezes and the switch is handled while the lookup's
	// answer is in flight.
	oldMaster.freeze()
	masterAddr.Store(newMaster.addr)
	sentinel.switchMaster(oldMaster.addr, newMaster.addr)
	select {
	case <-oldMaster.hangups:
	case <-time.After(5 * time.Second):
		t.Fatal("the switch never closed the main pool's connection to the old master")
	}
	hold.release()

	select {
	case <-newMaster.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("the PubSub is not on the new master 5s after a stale lookup")
	}
}

// lookupEnv is a failover client with a PubSub subscribed on the first of its
// fake masters, an idle main-pool connection there, and a goroutine that keeps
// the PubSub reading so it redials after a broken connection.
type lookupEnv struct {
	masters    []*fakePubSubMaster
	masterAddr atomic.Value
	sentinel   *fakeSwitchSentinel
	client     *redis.Client
	pubsub     *redis.PubSub
}

func newLookupEnv(t *testing.T, masters int) *lookupEnv {
	t.Helper()
	e := &lookupEnv{}
	for range masters {
		e.masters = append(e.masters, newFakePubSubMaster(t))
	}
	e.masterAddr.Store(e.masters[0].addr)
	e.sentinel = newFakeSwitchSentinel(t, &e.masterAddr)
	e.client = redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:      "mymaster",
		SentinelAddrs:   []string{e.sentinel.addr},
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     -1,
	})
	ctx := context.Background()
	e.pubsub = e.client.Subscribe(ctx, "ch")
	t.Cleanup(func() {
		for _, m := range e.masters {
			m.dropConns()
		}
		_ = e.pubsub.Close()
		_ = e.client.Close()
	})
	if _, err := e.pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	waitForSentinelEvent(t, e.masters[0].subscribed, "the first master never saw SUBSCRIBE")
	waitForSentinelEvent(t, e.sentinel.subscribed, "the client never subscribed to +switch-master")
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := e.client.Ping(pingCtx).Err(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	go func() {
		for {
			if _, err := e.pubsub.ReceiveMessage(ctx); errors.Is(err, redis.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	return e
}

func waitForSentinelEvent(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

// TestSentinelPubSubDialLookupOverlappingSwitches checks a PubSub dial whose
// lookup answers with neither the master it started from nor the master a
// switch handled meanwhile set. One answer cannot tell an old answer from a
// new one, so the dial asks again, and the second answer counts. In each case
// the master the PubSub would hang on is frozen, and no later +switch-master
// event comes to rescue it.
func TestSentinelPubSubDialLookupOverlappingSwitches(t *testing.T) {
	t.Run("failback", func(t *testing.T) {
		// The lookup starts at A. Sentinel fails over to B and back to A
		// before answering A, but the client hears only of A->B; B froze,
		// which is why Sentinel failed back.
		e := newLookupEnv(t, 2)
		a, b := e.masters[0], e.masters[1]
		hold := e.sentinel.holdNextLookup()
		defer hold.release()
		a.dropSubscribers()
		waitForSentinelEvent(t, hold.entered, "the PubSub never looked up the master")
		b.freeze()
		e.sentinel.switchMaster(a.addr, b.addr)
		waitForSentinelEvent(t, a.hangups, "the A->B switch was never handled")
		hold.release()
		waitForSentinelEvent(t, a.subscribed, "the PubSub is not back on A after Sentinel failed back")
	})

	t.Run("many switches", func(t *testing.T) {
		// While the lookup runs, a dozen switches cycle through A, B and C,
		// and the lookup answers X, newer than all of them; C, the last
		// switch's master, froze.
		e := newLookupEnv(t, 4)
		x := e.masters[3]
		e.masterAddr.Store(x.addr)
		hold := e.sentinel.holdNextLookup()
		defer hold.release()
		e.masters[0].dropSubscribers()
		waitForSentinelEvent(t, hold.entered, "the PubSub never looked up the master")
		cur := 0
		for range 12 {
			next := (cur + 1) % 3
			e.sentinel.switchMaster(e.masters[cur].addr, e.masters[next].addr)
			cur = next
		}
		e.masters[cur].freeze()
		// Nothing tells when the last switch is handled; give the client time.
		time.Sleep(300 * time.Millisecond)
		hold.release()
		waitForSentinelEvent(t, x.subscribed, "the PubSub is not on X, the newer answer")
	})

	t.Run("answer from before the lookup", func(t *testing.T) {
		// A lagging Sentinel answers A, the master before B, to a lookup that
		// started at B, while B->C is handled. A froze.
		e := newLookupEnv(t, 3)
		a, b, c := e.masters[0], e.masters[1], e.masters[2]
		e.masterAddr.Store(b.addr)
		e.sentinel.switchMaster(a.addr, b.addr)
		waitForSentinelEvent(t, b.subscribed, "the PubSub never moved to B")
		a.freeze()
		e.masterAddr.Store(a.addr)
		hold := e.sentinel.holdNextLookup()
		defer hold.release()
		b.dropSubscribers()
		waitForSentinelEvent(t, hold.entered, "the PubSub never looked up the master")
		e.masterAddr.Store(c.addr)
		e.sentinel.switchMaster(b.addr, c.addr)
		time.Sleep(300 * time.Millisecond)
		hold.release()
		waitForSentinelEvent(t, c.subscribed, "the PubSub is not on C")
	})
}

// TestSentinelPubSubDialLookupsBounded checks that a dial whose lookups each
// overlap a switch stops looking up after the third and goes to the master
// the latest switch set. Every lookup answers X, which the dial would follow
// from a fourth lookup that no switch overlaps.
func TestSentinelPubSubDialLookupsBounded(t *testing.T) {
	e := newLookupEnv(t, 5)
	x := e.masters[4]
	e.masterAddr.Store(x.addr)
	hold := e.sentinel.holdNextLookup()
	defer func() { hold.release() }()
	e.masters[0].dropSubscribers()
	for i := range 3 {
		waitForSentinelEvent(t, hold.entered, fmt.Sprintf("lookup %d never came", i+1))
		e.sentinel.switchMaster(e.masters[i].addr, e.masters[i+1].addr)
		// Nothing tells when the switch is handled; give the client time.
		time.Sleep(200 * time.Millisecond)
		prev := hold
		if i < 2 {
			hold = e.sentinel.holdNextLookup()
		}
		prev.release()
	}
	waitForSentinelEvent(t, e.masters[3].subscribed, "the PubSub is not on the latest switch's master after three lookups")
	select {
	case <-x.subscribed:
		t.Fatal("the PubSub looked up a fourth time and followed X")
	default:
	}
}
