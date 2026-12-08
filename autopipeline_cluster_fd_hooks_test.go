package redis

import (
	"context"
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
