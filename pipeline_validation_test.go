package redis

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestPipelineClientValidationErrors(t *testing.T) {
	ctx := context.Background()
	client := NewClient(&Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })

	t.Run("plain pipeline records failures and skips invalid commands", func(t *testing.T) {
		pipe := client.Pipeline().(*Pipeline)
		var executed []Cmder
		pipe.exec = func(_ context.Context, cmds []Cmder) error {
			executed = append(executed, cmds...)
			return nil
		}

		first := pipe.MemoryUsage(ctx, "key", 1, 2)
		valid := pipe.Set(ctx, "key", "value", 0)
		last := pipe.BitFieldRO(ctx, "bits", "u8", 0, "u4")

		cmds, err := pipe.Exec(ctx)
		if err == nil || err.Error() != "MemoryUsage expects single sample count" {
			t.Fatalf("Exec error = %v, want MemoryUsage validation error", err)
		}
		if first.Err() == nil || last.Err() == nil {
			t.Fatalf("validation errors were not preserved: first=%v last=%v", first.Err(), last.Err())
		}
		if len(cmds) != 3 || cmds[0] != first || cmds[1] != valid || cmds[2] != last {
			t.Fatalf("Exec returned %d commands in unexpected order", len(cmds))
		}
		if len(executed) != 1 || executed[0] != valid {
			t.Fatalf("executor received %d commands, want only the valid command", len(executed))
		}
	})

	t.Run("transaction aborts before sending", func(t *testing.T) {
		pipe := client.TxPipeline().(*Pipeline)
		executed := false
		pipe.exec = func(_ context.Context, _ []Cmder) error {
			executed = true
			return nil
		}

		valid := pipe.Set(ctx, "key", "value", 0)
		invalid := pipe.SetArgs(ctx, "key", "value", SetArgs{Mode: "IFDEQ"})

		cmds, err := pipe.Exec(ctx)
		if !errors.Is(err, errZeroMatchDigest) {
			t.Fatalf("Exec error = %v, want %v", err, errZeroMatchDigest)
		}
		if executed {
			t.Fatal("transaction executor ran despite a client-side validation error")
		}
		if len(cmds) != 2 || cmds[0] != valid || cmds[1] != invalid {
			t.Fatalf("Exec returned %d commands, want both queued commands", len(cmds))
		}
	})

	t.Run("direct client stays local", func(t *testing.T) {
		dials := 0
		direct := NewClient(&Options{
			Addr: "127.0.0.1:1",
			Dialer: func(context.Context, string, string) (net.Conn, error) {
				dials++
				return nil, errors.New("unexpected dial")
			},
		})
		t.Cleanup(func() { _ = direct.Close() })

		cmd := direct.SetArgs(ctx, "key", "value", SetArgs{Mode: "IFDEQ"})
		if !errors.Is(cmd.Err(), errZeroMatchDigest) {
			t.Fatalf("SetArgs error = %v, want %v", cmd.Err(), errZeroMatchDigest)
		}
		if dials != 0 {
			t.Fatalf("validation failure dialed %d times, want 0", dials)
		}
	})
}
