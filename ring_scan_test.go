package redis_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// A SCAN cursor is valid only on the shard that returned it, so every page of
// one iteration must reach the same shard, whatever the cursor value.
func TestRingScanPagesStayOnOneShard(t *testing.T) {
	ctx := context.Background()
	ring := redis.NewRing(&redis.RingOptions{
		Addrs: map[string]string{
			"a": "127.0.0.1:1", "b": "127.0.0.1:2", "c": "127.0.0.1:3", "d": "127.0.0.1:4",
		},
		HeartbeatFrequency: time.Hour,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			t.Error("unexpected dial")
			return nil, net.ErrClosed
		},
	})
	defer ring.Close()

	var mu sync.Mutex
	seen := map[string]int{}
	if err := ring.ForEachShard(ctx, func(_ context.Context, c *redis.Client) error {
		c.AddHook(shardRecorderHook{addr: c.Options().Addr, mu: &mu, seen: seen})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	const n = 40
	for cursor := uint64(0); cursor < n; cursor++ {
		ring.Scan(ctx, cursor, "", 10)
		ring.ScanType(ctx, cursor, "key:*", 10, "string")
		ring.Do(ctx, "scan", cursor, "count", 10)
		pipe := ring.Pipeline()
		pipe.Scan(ctx, cursor, "", 10)
		_, _ = pipe.Exec(ctx)
	}

	if len(seen) != 1 {
		t.Fatalf("SCAN pages reached %d shards, want 1: %v", len(seen), seen)
	}
	for addr, got := range seen {
		if got != 4*n {
			t.Fatalf("shard %s got %d SCAN pages, want %d", addr, got, 4*n)
		}
	}
}
