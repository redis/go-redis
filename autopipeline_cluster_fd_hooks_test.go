package redis

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type fdClusterHookKey struct{}

// fdOrderHook records the commands it sees. As the outer hook it marks the
// context; as the inner hook it records whether it ran inside the outer one.
type fdOrderHook struct {
	mu     *sync.Mutex
	seen   *[]string
	outer  bool
	nested *bool
}

func (fdOrderHook) DialHook(next DialHook) DialHook { return next }

func (h fdOrderHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		if cmd.Name() != "set" && cmd.Name() != "get" {
			return next(ctx, cmd)
		}
		h.mu.Lock()
		*h.seen = append(*h.seen, cmd.Name())
		if !h.outer && ctx.Value(fdClusterHookKey{}) == nil {
			*h.nested = false
		}
		h.mu.Unlock()
		if h.outer {
			ctx = context.WithValue(ctx, fdClusterHookKey{}, true)
		}
		return next(ctx, cmd)
	}
}

func (fdOrderHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// Process hooks added to a ClusterClient run on the full-duplex path, around
// the node client's hooks, as they do for a plain cluster command.
func TestClusterFDRunsClusterProcessHooks(t *testing.T) {
	for _, blocking := range []bool{true, false} {
		_ = dialClusterFDTest(t).Close() // skips when no cluster is reachable
		cc := NewClusterClient(&ClusterOptions{Addrs: clusterFDTestAddrs})
		t.Cleanup(func() { _ = cc.Close() })

		var mu sync.Mutex
		var clusterSeen, nodeSeen []string
		nested := true
		cc.AddHook(fdOrderHook{mu: &mu, seen: &clusterSeen, outer: true})
		cc.OnNewNode(func(node *Client) {
			node.AddHook(fdOrderHook{mu: &mu, seen: &nodeSeen, nested: &nested})
		})

		cfg := &AutoPipelineOptions{FullDuplex: true}
		var ap *AutoPipeliner
		var err error
		if blocking {
			ap, err = cc.AutoPipelineWithOptions(cfg)
		} else {
			ap, err = cc.AsyncAutoPipelineWithOptions(cfg)
		}
		if err != nil {
			t.Fatal(err)
		}
		if ap.clusterFD == nil {
			t.Fatal("full duplex did not engage on the cluster")
		}

		ctx := context.Background()
		if err := ap.Set(ctx, "fd:hooks:k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if err := ap.Get(ctx, "fd:hooks:k").Err(); err != nil {
			t.Fatal(err)
		}
		_ = ap.Close()

		mu.Lock()
		if len(clusterSeen) != 2 || clusterSeen[0] != "set" || clusterSeen[1] != "get" {
			t.Errorf("blocking=%t: cluster hooks saw %q, want set and get", blocking, clusterSeen)
		}
		if len(nodeSeen) != 2 {
			t.Errorf("blocking=%t: node hooks saw %q, want set and get", blocking, nodeSeen)
		}
		if !nested {
			t.Errorf("blocking=%t: a node hook ran outside the cluster hook", blocking)
		}
		mu.Unlock()
	}
}

var errFDNodeHookBlocked = errors.New("blocked by the node hook")

// fdNodeBlockHook returns an error for GET without calling next.
type fdNodeBlockHook struct{}

func (fdNodeBlockHook) DialHook(next DialHook) DialHook { return next }

func (fdNodeBlockHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		if cmd.Name() == "get" {
			return errFDNodeHookBlocked
		}
		return next(ctx, cmd)
	}
}

func (fdNodeBlockHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// fdReadErrHook reads cmd.Err() after next, as a tracing hook does.
type fdReadErrHook struct {
	mu   *sync.Mutex
	seen *[]error
}

func (fdReadErrHook) DialHook(next DialHook) DialHook { return next }

func (h fdReadErrHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "get" {
			h.mu.Lock()
			*h.seen = append(*h.seen, cmd.Err())
			h.mu.Unlock()
		}
		return err
	}
}

func (fdReadErrHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// A cluster hook that reads cmd.Err() after a node hook short-circuited must
// see the node hook's error. The command is already on the wire, so the reply
// reader writes into cmd until the command completes. Run with -race.
func TestClusterFDNodeHookShortCircuitIsVisibleToClusterHook(t *testing.T) {
	_ = dialClusterFDTest(t).Close() // skips when no cluster is reachable
	cc := NewClusterClient(&ClusterOptions{Addrs: clusterFDTestAddrs})
	t.Cleanup(func() { _ = cc.Close() })

	var mu sync.Mutex
	var seen []error
	cc.AddHook(fdReadErrHook{mu: &mu, seen: &seen})
	cc.OnNewNode(func(node *Client) {
		node.AddHook(fdNodeBlockHook{})
	})

	ap, err := cc.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
	if err != nil {
		t.Fatal(err)
	}
	if ap.clusterFD == nil {
		t.Fatal("full duplex did not engage on the cluster")
	}

	ctx := context.Background()
	if err := ap.Set(ctx, "fd:hooks:short", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		if err := ap.Get(ctx, "fd:hooks:short").Err(); !errors.Is(err, errFDNodeHookBlocked) {
			t.Fatalf("Get err = %v, want the node hook's error", err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 200 {
		t.Fatalf("cluster hook ran %d times, want 200", len(seen))
	}
	for i, err := range seen {
		if !errors.Is(err, errFDNodeHookBlocked) {
			t.Fatalf("cluster hook call %d read cmd.Err() = %v, want the node hook's error", i, err)
		}
	}
}
