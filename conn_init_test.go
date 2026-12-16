package redis_test

import (
	"context"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
)

// connInitHook records, for each command it sees, whether it ran as part of a
// connection's handshake.
type connInitHook struct {
	mu   *sync.Mutex
	init map[string]bool
}

func (connInitHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h connInitHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.init[cmd.Name()] = redis.IsConnInit(ctx)
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h connInitHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		h.init["pipeline"] = redis.IsConnInit(ctx)
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// The handshake of a new connection runs through the client's hooks with a
// context that IsConnInit reports, on a plain client and on a full-duplex
// autopipeliner alike. The command that opened the connection does not.
func TestIsConnInitMarksTheHandshake(t *testing.T) {
	for _, fullDuplex := range []bool{false, true} {
		opt := apTestOptions()
		opt.Protocol = 3
		client := redis.NewClient(opt)
		t.Cleanup(func() { _ = client.Close() })
		hook := connInitHook{mu: &sync.Mutex{}, init: map[string]bool{}}
		client.AddHook(hook)

		var c redis.Cmdable = client
		if fullDuplex {
			opts := redis.DefaultBlockingAutoPipelineOptions()
			opts.FullDuplex = true
			ap, err := client.AutoPipelineWithOptions(opts)
			if err != nil {
				t.Fatal(err)
			}
			c = ap
		}

		ctx := context.Background()
		if err := c.Set(ctx, "conninit:k", "v", 0).Err(); err != nil {
			t.Skipf("redis not reachable at %s: %v", opt.Addr, err)
		}

		hook.mu.Lock()
		if got, ok := hook.init["hello"]; !ok || !got {
			t.Errorf("fullDuplex=%t: HELLO seen=%t init=%t, want an init command", fullDuplex, ok, got)
		}
		if got, ok := hook.init["pipeline"]; ok && !got {
			t.Errorf("fullDuplex=%t: the handshake pipeline is not marked as init", fullDuplex)
		}
		if hook.init["set"] {
			t.Errorf("fullDuplex=%t: SET is marked as init", fullDuplex)
		}
		hook.mu.Unlock()
		if redis.IsConnInit(ctx) {
			t.Error("a plain context is marked as init")
		}
	}
}
