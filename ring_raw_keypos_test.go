package redis_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// rawCmdShardRecorder records which shard each raw command is sent to. It
// answers the command without touching the network, like shardRecorderHook.
type rawCmdShardRecorder struct {
	addr string
	mu   *sync.Mutex
	seen map[string]string
}

func (h rawCmdShardRecorder) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h rawCmdShardRecorder) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.seen[fmt.Sprint(cmd.Args())] = h.addr
		h.mu.Unlock()
		return nil
	}
}

func (h rawCmdShardRecorder) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		for _, cmd := range cmds {
			h.seen[fmt.Sprint(cmd.Args())] = h.addr
		}
		h.mu.Unlock()
		return nil
	}
}

// A raw command whose key is not args[1] must reach the shard that owns the
// key. PFDEBUG takes its key at position 2; the legacy FT document commands
// take the index at position 1 and the document key at position 2. Without a
// raw-key fallback case Ring hashes args[1] ("getreg", the index name) and
// sends the command to a fixed shard, where keys on other shards do not exist.
func TestRingRawCommandsRouteByTheirKey(t *testing.T) {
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
	seen := make(map[string]string)
	if err := ring.ForEachShard(ctx, func(_ context.Context, c *redis.Client) error {
		c.AddHook(rawCmdShardRecorder{addr: c.Options().Addr, mu: &mu, seen: seen})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	commands := []struct {
		name string
		args func(key string) []interface{}
	}{
		{"PFDEBUG GETREG", func(k string) []interface{} { return []interface{}{"pfdebug", "getreg", k} }},
		{"PFDEBUG DECODE", func(k string) []interface{} { return []interface{}{"PFDEBUG", "DECODE", k} }},
		{"FT.ADD", func(k string) []interface{} { return []interface{}{"ft.add", "idx", k, 1} }},
		{"FT.SAFEADD", func(k string) []interface{} { return []interface{}{"FT.SAFEADD", "idx", k, 1, "NOSAVE"} }},
		{"FT.DEL", func(k string) []interface{} { return []interface{}{"ft.del", "idx", k} }},
		{"FT.GET", func(k string) []interface{} { return []interface{}{"ft.get", "idx", k} }},
	}

	// Use enough keys that every shard owns at least one: routing by a fixed
	// non-key argument then fails for the keys on the other shards.
	keys := make([]string, 0, 32)
	for i := 0; i < 32; i++ {
		keys = append(keys, fmt.Sprintf("raw:key:%d", i))
	}
	owners := make(map[string]string, len(keys))
	shards := make(map[string]struct{})
	for _, key := range keys {
		owner, err := ring.GetShardClientForKey(key)
		if err != nil {
			t.Fatal(err)
		}
		addr := owner.Options().Addr
		owners[key] = addr
		shards[addr] = struct{}{}
	}
	if want := len(ring.GetShardClients()); len(shards) != want {
		t.Fatalf("test keys span %d of %d shards", len(shards), want)
	}

	for _, command := range commands {
		for _, key := range keys {
			args := command.args(key)
			ring.Do(ctx, args...)
			got, ok := seen[fmt.Sprint(args)]
			if !ok {
				t.Fatalf("%s for %s did not reach a shard", command.name, key)
			}
			if got != owners[key] {
				t.Errorf("%s for %s reached shard %q, want %q (the key's owner)", command.name, key, got, owners[key])
			}
			delete(seen, fmt.Sprint(args))
		}
	}
}
