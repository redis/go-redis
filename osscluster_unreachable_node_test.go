package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// fakeHosts connects a ClusterClient to in-memory nodes, so that a test can
// use realistic timeouts with the fake clock of synctest.
type fakeHosts struct {
	mu    sync.Mutex
	nodes map[string]func(args []string) string // reply of the node at an address
	dials map[string]int
}

// dial connects to a node. An address without a node behaves like a lost
// machine: nothing answers, so only the timeout ends the attempt.
func (h *fakeHosts) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	h.mu.Lock()
	if h.dials == nil {
		h.dials = make(map[string]int)
	}
	h.dials[addr]++
	reply := h.nodes[addr]
	h.mu.Unlock()
	if reply == nil {
		<-ctx.Done()
		return nil, &net.OpError{Op: "dial", Net: network, Err: ctx.Err()}
	}
	client, server := net.Pipe()
	go serveFallbackTestConn(server, reply)
	return client, nil
}

func (h *fakeHosts) dialCount(addr string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.dials[addr]
}

// newClient returns a client that is closed, with its background work, before
// the synctest bubble ends.
func (h *fakeHosts) newClient(t *testing.T, opt *ClusterOptions) *ClusterClient {
	opt.Dialer = h.dial
	opt.DialTimeout = unreachableDialTimeout
	opt.DialerRetries = 5
	opt.Protocol = 3
	opt.DisableIdentity = true
	opt.MinRetryBackoff, opt.MaxRetryBackoff = -1, -1
	opt.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	client := NewClusterClient(opt)
	t.Cleanup(func() {
		_ = client.Close()
		time.Sleep(time.Minute)
	})
	return client
}

const (
	lostAddr    = "10.0.0.1:6379"
	healthyAddr = "10.0.0.2:6379"

	unreachableDialTimeout = 5 * time.Second
	// noticeLostHost is enough for one dial attempt but not for two.
	noticeLostHost = unreachableDialTimeout + time.Second
)

func okNodeReply(args []string) string {
	switch args[0] {
	case "hello":
		return "%0\r\n"
	case "get":
		return "$2\r\nok\r\n"
	case "exec":
		return "*1\r\n$2\r\nok\r\n"
	}
	return "+OK\r\n"
}

// TestClusterLeavesUnreachableOwner covers a failover after the machine of a
// primary is lost. Its address answers with nothing at all: no MOVED, no
// refused connection, no reset. The client must look for the new owner when
// the first dial attempt times out, both for callers that wait and for
// callers with a deadline shorter than DialTimeout.
func TestClusterLeavesUnreachableOwner(t *testing.T) {
	get := func(ctx context.Context, client *ClusterClient, mode string) (val string, err error) {
		switch mode {
		case "pipeline", "txpipeline":
			run := client.Pipelined
			if mode == "txpipeline" {
				run = client.TxPipelined
			}
			var cmd *StringCmd
			if _, err := run(ctx, func(pipe Pipeliner) error { cmd = pipe.Get(ctx, "key"); return nil }); err != nil {
				return "", err
			}
			return cmd.Result()
		case "watch":
			err = client.Watch(ctx, func(tx *Tx) (err error) { val, err = tx.Get(ctx, "key").Result(); return err }, "key")
			return val, err
		}
		return client.Get(ctx, "key").Result()
	}

	for _, mode := range []string{"single", "single-nopolicy", "pipeline", "txpipeline", "watch"} {
		for _, deadline := range []time.Duration{0, 300 * time.Millisecond} {
			t.Run(fmt.Sprintf("%s/deadline=%v", mode, deadline), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					hosts := &fakeHosts{nodes: map[string]func([]string) string{healthyAddr: okNodeReply}}
					var loads atomic.Int32
					client := hosts.newClient(t, &ClusterOptions{
						DisableRoutingPolicies: mode == "single-nopolicy",
						ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
							owner := healthyAddr
							if loads.Add(1) == 1 {
								owner = lostAddr
							}
							return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: owner}}}}, nil
						},
					})

					start := time.Now()
					var val string
					var err error
					for {
						ctx, cancel := context.Background(), func() {}
						if deadline > 0 {
							ctx, cancel = context.WithTimeout(ctx, deadline)
						}
						val, err = get(ctx, client, mode)
						cancel()
						if err == nil || deadline == 0 || time.Since(start) > noticeLostHost {
							break
						}
					}
					if err != nil || val != "ok" {
						t.Fatalf("get = %q, %v after %v; want ok, nil (topology loads: %d)", val, err, time.Since(start), loads.Load())
					}
					if took := time.Since(start); took > noticeLostHost {
						t.Fatalf("recovered after %v, want one dial timeout", took)
					}
				})
			})
		}
	}
}

// TestClusterSubscribeReloadsWhenDialTimesOut covers subscribe attempts that
// end with the context of the caller before DialTimeout. A deadline is the only
// sign of a lost host that such a caller ever gets, so it has to reload the
// topology. A cancellation is no sign of anything.
func TestClusterSubscribeReloadsWhenDialTimesOut(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hosts := &fakeHosts{nodes: map[string]func([]string) string{healthyAddr: okNodeReply}}
				var loads atomic.Int32
				client := hosts.newClient(t, &ClusterOptions{ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
					owner := healthyAddr
					if loads.Add(1) == 1 {
						owner = lostAddr
					}
					return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: owner}}}}, nil
				}})
				state, err := client.state.Get(context.Background())
				if err != nil {
					t.Fatal(err)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				defer cancel()
				if canceled {
					time.AfterFunc(100*time.Millisecond, cancel)
				}
				defer client.Subscribe(ctx, "channel").Close()
				synctest.Wait()
				if hosts.dialCount(lostAddr) == 0 {
					t.Fatal("the subscriber did not dial the owner")
				}
				if got, want := loads.Load() > 1, !canceled; got != want {
					t.Errorf("reloaded = %v, want %v", got, want)
				}
				if got, want := state.Masters[0].unreachable.Load(), !canceled; got != want {
					t.Errorf("unreachable = %v, want %v", got, want)
				}
			})
		})
	}
}

// TestClusterReloadDoesNotWaitForUnreachableNodes covers topology discovery
// while machines are lost. A node that just stopped answering is asked last,
// and one that is not known to be lost costs a single dial attempt. A node
// that answers again, even over an open connection, is asked first again.
func TestClusterReloadDoesNotWaitForUnreachableNodes(t *testing.T) {
	const otherLostAddr = "10.0.0.3:6379"
	const bothLost = 2*unreachableDialTimeout + time.Second
	for _, tc := range []struct {
		name         string
		failed       []string // nodes whose last contact was a transport error
		first, later time.Duration
	}{
		{"known", []string{lostAddr, otherLostAddr}, 0, 0},
		{"unknown", nil, bothLost, bothLost},
		{"healthy node failed once", []string{lostAddr, otherLostAddr, healthyAddr}, bothLost, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hosts := &fakeHosts{nodes: map[string]func([]string) string{healthyAddr: func(args []string) string {
					switch {
					case args[0] == "cluster" && args[1] == "slots":
						return slotsReply(slotRange{0, 5460, healthyAddr}, slotRange{5461, 10922, lostAddr}, slotRange{10923, 16383, otherLostAddr})
					case args[0] == "cluster":
						return "-ERR unknown subcommand\r\n"
					}
					return okNodeReply(args)
				}}}
				client := hosts.newClient(t, &ClusterOptions{Addrs: []string{healthyAddr}})
				ctx := context.Background()
				state, err := client.state.Reload(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, node := range state.Masters {
					if slices.Contains(tc.failed, node.Client.opt.Addr) {
						client.reloadOnTransportError(node, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")})
					}
				}
				limit := tc.first
				for range 20 { // nodes are asked in random order
					start := time.Now()
					if _, err := client.state.Reload(ctx); err != nil {
						t.Fatal(err)
					}
					if took := time.Since(start); took > limit {
						t.Fatalf("reload took %v, want <= %v (dials: %d, %d)", took, limit, hosts.dialCount(lostAddr), hosts.dialCount(otherLostAddr))
					}
					limit = tc.later
				}
			})
		})
	}
}

// TestClusterStateRetired pins which nodes a waiting command has to leave.
func TestClusterStateRetired(t *testing.T) {
	client := NewClusterClient(&ClusterOptions{Addrs: []string{lostAddr}})
	defer client.Close()
	shard := func(nodes ...Node) []ClusterShard {
		return []ClusterShard{{Slots: []SlotRange{{Start: 0, End: 16383}}, Nodes: nodes}}
	}
	node := func(addr, role, health string) Node {
		host, _, _ := net.SplitHostPort(addr)
		return Node{ID: addr, Endpoint: host, Port: 6379, Role: role, Health: health}
	}
	load := func(shards []ClusterShard) *clusterState {
		t.Helper()
		state, err := newClusterStateFromShards(client.nodes, shards, healthyAddr, false)
		if err != nil {
			t.Fatal(err)
		}
		return state
	}
	nodeAt := func(addr string) *clusterNode {
		t.Helper()
		n, err := client.nodes.GetOrCreate(addr)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	if state := load(shard(node(healthyAddr, "master", "online"))); state.retired(nodeAt(lostAddr)) {
		t.Error("a node known only from a redirect is retired")
	}
	if state := load(shard(node(lostAddr, "master", "online"), node(healthyAddr, "replica", "online"))); state.retired(nodeAt(lostAddr)) {
		t.Error("the owner is retired")
	}
	if state := load(shard(node(lostAddr, "master", "fail"), node(healthyAddr, "replica", "online"))); state.retired(nodeAt(lostAddr)) {
		t.Error("a failed owner is retired before another node takes over")
	}
	// After a failover Redis lists the old owner as a failed master of the shard.
	if state := load(shard(node(lostAddr, "master", "fail"), node(healthyAddr, "master", "online"))); !state.retired(nodeAt(lostAddr)) {
		t.Error("the old owner is not retired after a failover")
	}
	if state := load(shard(node(healthyAddr, "master", "online"), node(lostAddr, "replica", "fail"))); !state.retired(nodeAt(lostAddr)) {
		t.Error("a failed replica is not retired")
	}
	if state := load(shard(node(healthyAddr, "master", "online"))); !state.retired(nodeAt(lostAddr)) {
		t.Error("a node that left the cluster is not retired")
	}
}
