package redis

import (
	"context"
	"runtime"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// A server-declared array length must not drive a matching allocation before
// any element arrives. The reply below claims 2^40 elements and then ends, so
// the read must fail on the first element while allocating only a bounded
// amount, not 2^40 * 8 bytes.
func TestIntSliceCmdDeclaredLenDoesNotPreallocateHuge(t *testing.T) {
	cmd := NewIntSliceCmd(context.Background())
	rd := proto.NewReader(strings.NewReader("*1099511627776\r\n"))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := cmd.readReply(rd)
	runtime.ReadMemStats(&after)

	if err == nil {
		t.Fatal("readReply with truncated huge array: expected error, got nil")
	}
	if len(cmd.val) != 0 {
		t.Fatalf("readReply with truncated huge array: got %d elements, want 0", len(cmd.val))
	}
	if delta := after.TotalAlloc - before.TotalAlloc; delta >= 64<<20 {
		t.Fatalf("readReply with declared length 2^40 allocated %d bytes, want < %d", delta, 64<<20)
	}
}
