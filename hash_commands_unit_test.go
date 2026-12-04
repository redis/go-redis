package redis

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// TestHGetEXWithArgsArgs checks that HGetEXWithArgs builds HGETEX with and
// without options. Nil options send the same command as HGetEX.
func TestHGetEXWithArgsArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		options *HGetEXOptions
		want    []interface{}
	}{
		{
			name: "nil_options",
			want: []interface{}{"HGETEX", "key", "FIELDS", 2, "f1", "f2"},
		},
		{
			name:    "empty_options",
			options: &HGetEXOptions{},
			want:    []interface{}{"HGETEX", "key", "FIELDS", 2, "f1", "f2"},
		},
		{
			name:    "ex",
			options: &HGetEXOptions{ExpirationType: HGetEXExpirationEX, ExpirationVal: 60},
			want:    []interface{}{"HGETEX", "key", "EX", int64(60), "FIELDS", 2, "f1", "f2"},
		},
		{
			name:    "persist",
			options: &HGetEXOptions{ExpirationType: HGetEXExpirationPERSIST},
			want:    []interface{}{"HGETEX", "key", "PERSIST", "FIELDS", 2, "f1", "f2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			cmd := captureCmdable(&captured).HGetEXWithArgs(ctx, "key", tt.options, "f1", "f2")
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}

// TestHSetEXWithArgsArgs checks that HSetEXWithArgs builds HSETEX with and
// without options. Nil options send the same command as HSetEX.
func TestHSetEXWithArgsArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		options *HSetEXOptions
		want    []interface{}
	}{
		{
			name: "nil_options",
			want: []interface{}{"HSETEX", "key", "FIELDS", 1, "f1", "v1"},
		},
		{
			name:    "empty_options",
			options: &HSetEXOptions{},
			want:    []interface{}{"HSETEX", "key", "FIELDS", 1, "f1", "v1"},
		},
		{
			name:    "fnx_ex",
			options: &HSetEXOptions{Condition: HSetEXFNX, ExpirationType: HSetEXExpirationEX, ExpirationVal: 60},
			want:    []interface{}{"HSETEX", "key", "FNX", "EX", int64(60), "FIELDS", 1, "f1", "v1"},
		},
		{
			name:    "keepttl",
			options: &HSetEXOptions{ExpirationType: HSetEXExpirationKEEPTTL},
			want:    []interface{}{"HSETEX", "key", "KEEPTTL", "FIELDS", 1, "f1", "v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			cmd := captureCmdable(&captured).HSetEXWithArgs(ctx, "key", tt.options, "f1", "v1")
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}

// TestHGetDelHGetEXSliceArgs checks that the Slice variants send the same
// commands as HGetDel and HGetEXWithArgs.
func TestHGetDelHGetEXSliceArgs(t *testing.T) {
	ctx := context.Background()
	var captured Cmder
	c := captureCmdable(&captured)

	if got, want := c.HGetDelSlice(ctx, "key", "f1", "f2").Args(), c.HGetDel(ctx, "key", "f1", "f2").Args(); !reflect.DeepEqual(got, want) {
		t.Errorf("HGetDelSlice args mismatch\n got: %#v\nwant: %#v", got, want)
	}

	for _, options := range []*HGetEXOptions{
		nil,
		{ExpirationType: HGetEXExpirationEX, ExpirationVal: 60},
		{ExpirationType: HGetEXExpirationPERSIST},
	} {
		got := c.HGetEXWithArgsSlice(ctx, "key", options, "f1", "f2").Args()
		want := c.HGetEXWithArgs(ctx, "key", options, "f1", "f2").Args()
		if !reflect.DeepEqual(got, want) {
			t.Errorf("HGetEXWithArgsSlice(%+v) args mismatch\n got: %#v\nwant: %#v", options, got, want)
		}
	}
	if got, want := c.HGetEXWithArgsSlice(ctx, "key", nil, "f1").Args(), c.HGetEX(ctx, "key", "f1").Args(); !reflect.DeepEqual(got, want) {
		t.Errorf("HGetEXWithArgsSlice(nil) should send a plain HGETEX\n got: %#v\nwant: %#v", got, want)
	}
}

// TestHGetDelSliceKeepsMissingFields checks that a nil element in an HGETDEL or
// HGETEX reply is kept as nil by the Slice variants, while the StringSliceCmd
// methods turn it into "".
func TestHGetDelSliceKeepsMissingFields(t *testing.T) {
	replies := map[string]string{
		"resp2": "*3\r\n$1\r\n1\r\n$0\r\n\r\n$-1\r\n",
		"resp3": "*3\r\n$1\r\n1\r\n$0\r\n\r\n_\r\n",
	}
	for name, reply := range replies {
		t.Run(name, func(t *testing.T) {
			slice := NewSliceCmd(context.Background(), "HGETDEL", "key", "FIELDS", 3, "a", "empty", "missing")
			if err := slice.readReply(proto.NewReader(strings.NewReader(reply))); err != nil {
				t.Fatal(err)
			}
			if want := []interface{}{"1", "", nil}; !reflect.DeepEqual(slice.Val(), want) {
				t.Errorf("SliceCmd val = %#v, want %#v", slice.Val(), want)
			}

			strs := NewStringSliceCmd(context.Background(), "HGETDEL", "key", "FIELDS", 3, "a", "empty", "missing")
			if err := strs.readReply(proto.NewReader(strings.NewReader(reply))); err != nil {
				t.Fatal(err)
			}
			if want := []string{"1", "", ""}; !reflect.DeepEqual(strs.Val(), want) {
				t.Errorf("StringSliceCmd val = %#v, want %#v", strs.Val(), want)
			}
		})
	}
}

func TestHGetDelHGetEXSliceScan(t *testing.T) {
	type data struct {
		F1    string `redis:"f1"`
		Empty string `redis:"empty"`
		N     int    `redis:"n"`
	}
	ctx := context.Background()
	var captured Cmder
	c := captureCmdable(&captured)
	opt := &HGetEXOptions{ExpirationType: HGetEXExpirationEX, ExpirationVal: 60}

	cmds := map[string]*SliceCmd{
		"HGetDelSlice":            c.HGetDelSlice(ctx, "key", "f1", "empty", "n", "missing"),
		"HGetEXWithArgsSlice nil": c.HGetEXWithArgsSlice(ctx, "key", nil, "f1", "empty", "n", "missing"),
		"HGetEXWithArgsSlice EX":  c.HGetEXWithArgsSlice(ctx, "key", opt, "f1", "empty", "n", "missing"),
		"HGetEXWithArgsSlice PERSIST": c.HGetEXWithArgsSlice(ctx, "key",
			&HGetEXOptions{ExpirationType: HGetEXExpirationPERSIST}, "f1", "empty", "n", "missing"),
	}
	for name, cmd := range cmds {
		t.Run(name, func(t *testing.T) {
			cmd.SetVal([]interface{}{"v1", "", "42", nil})
			var d data
			if err := cmd.Scan(&d); err != nil {
				t.Fatal(err)
			}
			if want := (data{F1: "v1", N: 42}); d != want {
				t.Errorf("got %+v, want %+v", d, want)
			}
		})
	}
}
