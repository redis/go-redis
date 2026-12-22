package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// TestClusterTransportErrorReloadsTopology covers a failover where the old
// primary still accepts connections but never answers (e.g. a load balancer
// port left behind a replaced pod). The client gets read timeouts, not MOVED,
// so it must reload the topology to find the new primary.
func TestClusterTransportErrorReloadsTopology(t *testing.T) {
	for _, mode := range []string{"single", "single-nopolicy", "pipeline", "txpipeline", "watch"} {
		t.Run(mode, func(t *testing.T) {
			var newGets atomic.Int32
			newSrv := "127.0.0.1" + newOKTestServer(t, &newGets)
			client, loads := newHungPrimaryClusterClient(t, newSrv, mode == "single-nopolicy")
			ctx := context.Background()

			run := func() *StringCmd {
				var get *StringCmd
				switch mode {
				case "pipeline":
					_, _ = client.Pipelined(ctx, func(pipe Pipeliner) error { get = pipe.Get(ctx, "key"); return nil })
				case "txpipeline":
					_, _ = client.TxPipelined(ctx, func(pipe Pipeliner) error { get = pipe.Get(ctx, "key"); return nil })
				case "watch":
					get = NewStringCmd(ctx)
					err := client.Watch(ctx, func(tx *Tx) error { get = tx.Get(ctx, "key"); return get.Err() }, "key")
					if err != nil {
						get.SetErr(err)
					}
				default:
					get = client.Get(ctx, "key")
				}
				return get
			}

			get := run()
			if mode == "txpipeline" {
				// A transaction is not replayed after a read error; the
				// reload it triggered must serve a later call.
				for deadline := time.Now().Add(2 * time.Second); get.Err() != nil && time.Now().Before(deadline); {
					get = run()
				}
			}
			if val, err := get.Result(); err != nil || val != "ok" {
				t.Fatalf("get = %q, %v; want ok, nil (topology loads: %d)", val, err, loads.Load())
			}
			if newGets.Load() == 0 {
				t.Fatal("new primary served no GET")
			}
		})
	}
}

func TestIsTransportError(t *testing.T) {
	timeout := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{io.EOF, true},
		{fmt.Errorf("wrapped: %w", io.ErrUnexpectedEOF), true},
		{timeout, true},
		{&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, true},
		{&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, true},
		// DialTimeout ends a dial through its context.
		{&net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}, true},
		{&net.OpError{Op: "dial", Net: "tcp", Err: context.Canceled}, false},
		{proto.RedisError("CLUSTERDOWN The cluster is down"), false},
		{pool.ErrPoolTimeout, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, false},
		{errors.New("hook error"), false},
	} {
		if got := isTransportError(tc.err); got != tc.want {
			t.Errorf("isTransportError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// TestClusterTransportErrorReloadsTopologyMultiSlot covers a cross-slot DEL
// split per slot by the metadata resolver.
func TestClusterTransportErrorReloadsTopologyMultiSlot(t *testing.T) {
	var dels atomic.Int32
	newSrv := "127.0.0.1" + newClusterCSCTestServer(t, func(cmd string) string {
		switch cmd {
		case "hello":
			return "%0\r\n"
		case "del":
			dels.Add(1)
			return ":1\r\n"
		}
		return "+OK\r\n"
	})
	client, loads := newHungPrimaryClusterClient(t, newSrv, false)
	client.SetCommandInfoResolver(NewCommandMetadataResolver())
	if n, err := client.Del(context.Background(), "a", "b").Result(); err != nil || n != 2 {
		t.Fatalf("del = %d, %v; want 2, nil (topology loads: %d)", n, err, loads.Load())
	}
	if got := dels.Load(); got != 2 {
		t.Fatalf("new primary served %d DEL fragments, want 2", got)
	}
}

// TestClusterTransportErrorReloadsTopologyWithoutRetry covers a command that
// is not replayed (NoRetry; blocking commands take the same branch): the
// topology must still reload.
func TestClusterTransportErrorReloadsTopologyWithoutRetry(t *testing.T) {
	for _, disablePolicies := range []bool{false, true} {
		t.Run(fmt.Sprintf("disableRoutingPolicies=%v", disablePolicies), func(t *testing.T) {
			var newGets atomic.Int32
			newSrv := "127.0.0.1" + newOKTestServer(t, &newGets)
			client, loads := newHungPrimaryClusterClient(t, newSrv, disablePolicies)
			ctx := context.Background()
			get := NewStringCmd(ctx, "get", "key")
			get.setNoRetry(true)
			if err := client.Process(ctx, get); err == nil {
				t.Fatal("GET on the hung primary succeeded")
			}
			for deadline := time.Now().Add(2 * time.Second); loads.Load() < 2 && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			if n := loads.Load(); n < 2 {
				t.Fatalf("topology loads = %d after a failed NoRetry GET, want >= 2", n)
			}
		})
	}
}

// TestClusterTransportErrorReloadsTopologyBroadcast covers an all-shards
// command: process returns fan-out errors before its own reload.
func TestClusterTransportErrorReloadsTopologyBroadcast(t *testing.T) {
	var newGets atomic.Int32
	newSrv := "127.0.0.1" + newOKTestServer(t, &newGets)
	client, loads := newHungPrimaryClusterClient(t, newSrv, false)
	client.SetCommandInfoResolver(NewCommandMetadataResolver())
	if err := client.DBSize(context.Background()).Err(); err == nil {
		t.Fatal("DBSIZE on the hung primary succeeded")
	}
	for deadline := time.Now().Add(2 * time.Second); loads.Load() < 2 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if n := loads.Load(); n < 2 {
		t.Fatalf("topology loads = %d after a failed DBSIZE broadcast, want >= 2", n)
	}
}

// TestClusterDialFailureReloadsTopologyWithoutRedirects covers a dial
// failure on the only allowed attempt (MaxRedirects < 0): the topology must
// still reload.
func TestClusterDialFailureReloadsTopologyWithoutRedirects(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused := ln.Addr().String()
	_ = ln.Close()

	for _, mode := range []string{"single", "single-nopolicy", "multislot", "watch", "subscribe"} {
		t.Run(mode, func(t *testing.T) {
			var loads atomic.Int32
			client := NewClusterClient(&ClusterOptions{
				Protocol:                 3,
				DisableIdentity:          true,
				DisableRoutingPolicies:   mode == "single-nopolicy",
				MaxRedirects:             -1,
				DialerRetries:            1,
				MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
					loads.Add(1)
					return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: refused}}}}, nil
				},
			})
			t.Cleanup(func() { _ = client.Close() })
			ctx := context.Background()
			switch mode {
			case "multislot":
				client.SetCommandInfoResolver(NewCommandMetadataResolver())
				err = client.Del(ctx, "a", "b").Err()
			case "watch":
				err = client.Watch(ctx, func(*Tx) error { return nil }, "key")
			case "subscribe":
				pubsub := client.Subscribe(ctx)
				defer pubsub.Close()
				err = pubsub.Subscribe(ctx, "key")
			default:
				err = client.Get(ctx, "key").Err()
			}
			if err == nil {
				t.Fatal("command on a refused endpoint succeeded")
			}
			for deadline := time.Now().Add(2 * time.Second); loads.Load() < 2 && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			if n := loads.Load(); n < 2 {
				t.Fatalf("topology loads = %d after a dial failure, want >= 2", n)
			}
		})
	}
}

// TestClusterPubSubMovesToNewPrimary covers a client that only subscribes:
// its reconnects must find the new primary without the help of a command.
func TestClusterPubSubMovesToNewPrimary(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused := ln.Addr().String()
	_ = ln.Close()
	newSrv := "127.0.0.1" + newClusterCSCTestServer(t, func(cmd string) string {
		switch cmd {
		case "hello":
			return "%0\r\n"
		case "subscribe", "ssubscribe":
			return fmt.Sprintf(">3\r\n$%d\r\n%s\r\n$3\r\nkey\r\n:1\r\n", len(cmd), cmd)
		}
		return "+OK\r\n"
	})

	for _, mode := range []string{"subscribe", "ssubscribe"} {
		t.Run(mode, func(t *testing.T) {
			var loads atomic.Int32
			client := NewClusterClient(&ClusterOptions{
				Protocol:                 3,
				DisableIdentity:          true,
				MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
					addr := newSrv
					if loads.Add(1) == 1 {
						addr = refused
					}
					return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: addr}}}}, nil
				},
			})
			t.Cleanup(func() { _ = client.Close() })
			ctx := context.Background()
			subscribe := client.Subscribe
			if mode == "ssubscribe" {
				subscribe = client.SSubscribe
			}
			pubsub := subscribe(ctx, "key")
			defer pubsub.Close()
			for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				msg, err := pubsub.ReceiveTimeout(ctx, time.Second)
				if err == nil {
					if sub, ok := msg.(*Subscription); !ok || sub.Kind != mode {
						t.Fatalf("received %v, want a %s confirmation", msg, mode)
					}
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("not subscribed on the new primary: %v (topology loads: %d)", err, loads.Load())
				}
			}
		})
	}
}

// newHungPrimaryClusterClient returns a client whose first topology load
// points at a node that never answers commands; later loads point at newSrv.
func newHungPrimaryClusterClient(t *testing.T, newSrv string, disableRoutingPolicies bool) (*ClusterClient, *atomic.Int32) {
	t.Helper()
	hung := make(chan struct{})
	oldSrv := "127.0.0.1" + newClusterCSCTestServer(t, func(cmd string) string {
		if cmd == "hello" {
			return "%0\r\n"
		}
		<-hung
		return "+OK\r\n"
	})
	t.Cleanup(func() { close(hung) }) // runs before the server cleanup

	loads := new(atomic.Int32)
	client := NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		DisableIdentity:          true,
		DisableRoutingPolicies:   disableRoutingPolicies,
		ReadTimeout:              100 * time.Millisecond,
		MaxRetries:               3,
		MinRetryBackoff:          50 * time.Millisecond,
		MaxRetryBackoff:          50 * time.Millisecond,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			addr := newSrv
			if loads.Add(1) == 1 {
				addr = oldSrv
			}
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: addr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client, loads
}
