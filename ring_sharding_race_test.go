package redis

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// SetAddrs snapshots c.shards under c.mu before calling newRingShards, but
// newRingShards then ranges over c.onNewNode without holding c.mu, while
// OnNewNode appends to that slice under the lock. A goroutine resharding via
// SetAddrs and one registering a callback via OnNewNode therefore race on the
// onNewNode slice. clusterNodes.GetOrCreateWithNodeAddress reads the same kind
// of callback list under its lock; the ring path missed it. Run with -race
// against the pre-fix tree to see the report at ring.go.
func TestRingShardingOnNewNodeConcurrent(t *testing.T) {
	opt := &RingOptions{Addrs: map[string]string{"shard0": ":6390"}}
	opt.init()

	c := newRingSharding(opt)
	defer c.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	// Register callbacks continuously for the whole duration of the resharding
	// loop so an append is in flight while newRingShards iterates the slice.
	done := make(chan struct{})
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				c.OnNewNode(func(*Client) {})
			}
		}
	}()

	go func() {
		defer wg.Done()
		defer close(done)
		for i := 0; i < 50; i++ {
			// Toggle the shard set so newRingShards creates a fresh shard on the
			// even iterations, which is what makes it iterate onNewNode.
			if i%2 == 0 {
				c.SetAddrs(map[string]string{"shard0": ":6390", "shard1": ":6391"})
			} else {
				c.SetAddrs(map[string]string{"shard0": ":6390"})
			}
		}
	}()

	wg.Wait()
}

func TestRingShardingGetByNameAfterClose(t *testing.T) {
	opt := &RingOptions{Addrs: map[string]string{"shard0": ":6390"}}
	opt.init()

	c := newRingSharding(opt)
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	shard, err := c.GetByName("shard0")
	if shard != nil {
		t.Fatalf("GetByName after Close returned shard %v, want nil", shard)
	}
	if !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("GetByName after Close error = %v, want %v", err, pool.ErrClosed)
	}
}

func TestRingPipelineConcurrentCloseNoPanic(t *testing.T) {
	for i := 0; i < 50; i++ {
		ring := NewRing(&RingOptions{
			Addrs: map[string]string{
				"shard0": "127.0.0.1:1",
				"shard1": "127.0.0.1:2",
			},
			MaxRetries:         -1,
			HeartbeatFrequency: time.Hour,
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return nil, errors.New("dial disabled")
			},
		})

		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				pipe := ring.Pipeline()
				pipe.Get(context.Background(), "a")
				pipe.Get(context.Background(), "b")
				_, _ = pipe.Exec(context.Background())
			}()
		}

		close(start)
		_ = ring.Close()
		wg.Wait()
	}
}
