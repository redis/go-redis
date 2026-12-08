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
		call func(time.Duration) Cmder
	}{
		{"BLMPop", func(timeout time.Duration) Cmder {
			return c.BLMPop(ctx, timeout, "left", 1, "key")
		}},
		{"BZMPop", func(timeout time.Duration) Cmder {
			return c.BZMPop(ctx, timeout, "min", 1, "key")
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
				cmd := command.call(tt.timeout)
				if got := fmt.Sprint(cmd.Args()[1]); got != tt.want {
					t.Errorf("timeout argument = %q, want %q", got, tt.want)
				}
			})
		}
	}
}
