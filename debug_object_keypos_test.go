package redis

import (
	"context"
	"testing"
)

// DEBUG OBJECT takes its key at args[2]. "debug" is otherwise keyless, so the
// typed command has to say where the key is or Ring and ClusterClient pick a
// node without looking at it.
func TestDebugObjectRoutesByItsKey(t *testing.T) {
	var got Cmder
	c := cmdable(func(_ context.Context, cmd Cmder) error { got = cmd; return nil })
	const K = "KEY_SENTINEL"
	c.DebugObject(context.Background(), K)

	pos := cmdFirstKeyPosWithInfo(got, nil)
	if pos <= 0 || pos >= len(got.Args()) || got.Args()[pos] != K {
		t.Fatalf("first key pos = %d for %v, want the index of %q", pos, got.Args(), K)
	}
}
