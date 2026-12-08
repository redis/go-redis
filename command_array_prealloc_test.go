package redis

import (
	"context"
	"runtime"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// A server can announce a huge array and send little or none of it. The typed
// reply parsers must not turn that peer-controlled count into an up-front
// allocation before the elements arrive.
func TestArrayReplyDoesNotPreallocateDeclaredLength(t *testing.T) {
	const declared = 20_000_000
	const budget = 64 << 20

	tests := []struct {
		name  string
		frame string
		read  func(*proto.Reader) error
	}{
		{
			name:  "StringSliceCmd",
			frame: "*20000000\r\n$",
			read: func(rd *proto.Reader) error {
				return NewStringSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "IntSliceCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewIntSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "UintSliceCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewUintSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "FloatSliceCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewFloatSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "BoolSliceCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewBoolSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "StringSliceSliceCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewStringSliceSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "KeyValueSliceCmd",
			frame: "*20000000\r\n*",
			read: func(rd *proto.Reader) error {
				return NewKeyValueSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "ZSliceCmd",
			frame: "*20000000\r\n*",
			read: func(rd *proto.Reader) error {
				return NewZSliceCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "MapStringStringCmd",
			frame: "*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewMapStringStringCmd(context.Background()).readReply(rd)
			},
		},
		{
			name:  "ScanCmd",
			frame: "*2\r\n:0\r\n*20000000\r\n",
			read: func(rd *proto.Reader) error {
				return NewScanCmd(context.Background(), nil).readReply(rd)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			err := tt.read(proto.NewReader(strings.NewReader(tt.frame)))
			runtime.ReadMemStats(&after)

			if err == nil {
				t.Fatalf("%s accepted an incomplete %d-element array", tt.name, declared)
			}
			if alloc := after.TotalAlloc - before.TotalAlloc; alloc > budget {
				t.Fatalf("%s allocated %d bytes from an announced %d-element array", tt.name, alloc, declared)
			}
		})
	}
}
