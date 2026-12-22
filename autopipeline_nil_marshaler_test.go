package redis

import (
	"context"
	"net/netip"
	"net/url"
	"testing"
	"time"
)

// A nil pointer argument whose MarshalBinary panics must be sized as an empty
// string, as the writer sends it, instead of failing the command.
func TestCmdApproxBytesNilBinaryMarshaler(t *testing.T) {
	ctx := context.Background()
	want, err := cmdApproxBytesSafe(NewStatusCmd(ctx, "set", "k", ""))
	if err != nil {
		t.Fatal(err)
	}

	for _, arg := range []interface{}{(*netip.Addr)(nil), (*url.URL)(nil), (*time.Time)(nil)} {
		got, err := cmdApproxBytesSafe(NewStatusCmd(ctx, "set", "k", arg))
		if err != nil {
			t.Errorf("%T: %v", arg, err)
		} else if got != want {
			t.Errorf("%T: got %d bytes, want %d", arg, got, want)
		}
	}
}
