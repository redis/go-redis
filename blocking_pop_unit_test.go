package redis

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestBlockingPopTimeoutArgs(t *testing.T) {
	ctx := context.Background()
	var captured Cmder
	c := captureCmdable(&captured)
	commands := []struct {
		name string
		// pos is the index of the timeout argument; -1 means the last argument.
		pos  int
		call func(time.Duration) Cmder
	}{
		{"BLMPop", 1, func(timeout time.Duration) Cmder {
			return c.BLMPop(ctx, timeout, "left", 1, "key")
		}},
		{"BZMPop", 1, func(timeout time.Duration) Cmder {
			return c.BZMPop(ctx, timeout, "min", 1, "key")
		}},
		{"BLPop", -1, func(timeout time.Duration) Cmder {
			return c.BLPop(ctx, timeout, "key1", "key2")
		}},
		{"BRPop", -1, func(timeout time.Duration) Cmder {
			return c.BRPop(ctx, timeout, "key1", "key2")
		}},
		{"BRPopLPush", -1, func(timeout time.Duration) Cmder {
			return c.BRPopLPush(ctx, "src", "dst", timeout)
		}},
		{"BLMove", -1, func(timeout time.Duration) Cmder {
			return c.BLMove(ctx, "src", "dst", "left", "right", timeout)
		}},
		{"BLMoveM", 5, func(timeout time.Duration) Cmder {
			return c.BLMoveM(ctx, "src", "dst", "left", "right", timeout, LMoveMArgs{})
		}},
		{"BZPopMax", -1, func(timeout time.Duration) Cmder {
			return c.BZPopMax(ctx, timeout, "key1", "key2")
		}},
		{"BZPopMin", -1, func(timeout time.Duration) Cmder {
			return c.BZPopMin(ctx, timeout, "key1", "key2")
		}},
	}
	tests := []struct {
		timeout time.Duration
		want    string
	}{
		{0, "0"},
		{500 * time.Millisecond, "0.5"},
		{1500 * time.Millisecond, "1.5"},
		{2 * time.Second, "2"},
	}

	for _, command := range commands {
		for _, tt := range tests {
			t.Run(command.name+"/"+tt.timeout.String(), func(t *testing.T) {
				args := command.call(tt.timeout).Args()
				pos := command.pos
				if pos < 0 {
					pos = len(args) - 1
				}
				if got := fmt.Sprint(args[pos]); got != tt.want {
					t.Errorf("timeout argument = %q, want %q", got, tt.want)
				}
			})
		}
	}
}
