package redis

import (
	"context"
	"reflect"
	"testing"
	"time"
)

// These tests assert the argument lists built by the XTRIM/XADD trimming
// commands without dispatching them to a server, with particular focus on
// the LIMIT clause semantics:
//   - limit == 0 omits the LIMIT clause (historical behavior);
//   - limit > 0 emits "LIMIT <limit>";
//   - limit < 0 (XTrimLimitDisabled) emits an explicit "LIMIT 0";
//   - exact ("=") trim commands never emit LIMIT.

func TestXTrim_LimitArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		call func(c cmdable) Cmder
		want []interface{}
	}{
		{
			name: "maxlen_approx_limit_omitted",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenApprox(ctx, "stream", 100, 0) },
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100)},
		},
		{
			name: "maxlen_approx_positive_limit",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenApprox(ctx, "stream", 100, 1000) },
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100), "limit", int64(1000)},
		},
		{
			name: "maxlen_approx_limit_disabled",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenApprox(ctx, "stream", 100, XTrimLimitDisabled) },
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100), "limit", int64(0)},
		},
		{
			name: "minid_approx_limit_omitted",
			call: func(c cmdable) Cmder { return c.XTrimMinIDApprox(ctx, "stream", "4-0", 0) },
			want: []interface{}{"xtrim", "stream", "minid", "~", "4-0"},
		},
		{
			name: "minid_approx_positive_limit",
			call: func(c cmdable) Cmder { return c.XTrimMinIDApprox(ctx, "stream", "4-0", 42) },
			want: []interface{}{"xtrim", "stream", "minid", "~", "4-0", "limit", int64(42)},
		},
		{
			name: "minid_approx_limit_disabled",
			call: func(c cmdable) Cmder { return c.XTrimMinIDApprox(ctx, "stream", "4-0", XTrimLimitDisabled) },
			want: []interface{}{"xtrim", "stream", "minid", "~", "4-0", "limit", int64(0)},
		},
		{
			name: "maxlen_exact_never_emits_limit",
			call: func(c cmdable) Cmder { return c.XTrimMaxLen(ctx, "stream", 100) },
			want: []interface{}{"xtrim", "stream", "maxlen", "=", int64(100)},
		},
		{
			name: "minid_exact_never_emits_limit",
			call: func(c cmdable) Cmder { return c.XTrimMinID(ctx, "stream", "4-0") },
			want: []interface{}{"xtrim", "stream", "minid", "=", "4-0"},
		},
		{
			name: "maxlen_approx_mode_limit_omitted",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenApproxMode(ctx, "stream", 100, 0, "KEEPREF") },
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100), "KEEPREF"},
		},
		{
			name: "maxlen_approx_mode_positive_limit",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenApproxMode(ctx, "stream", 100, 1000, "KEEPREF") },
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100), "limit", int64(1000), "KEEPREF"},
		},
		{
			name: "maxlen_approx_mode_limit_disabled",
			call: func(c cmdable) Cmder {
				return c.XTrimMaxLenApproxMode(ctx, "stream", 100, XTrimLimitDisabled, "KEEPREF")
			},
			want: []interface{}{"xtrim", "stream", "maxlen", "~", int64(100), "limit", int64(0), "KEEPREF"},
		},
		{
			name: "minid_approx_mode_limit_disabled",
			call: func(c cmdable) Cmder {
				return c.XTrimMinIDApproxMode(ctx, "stream", "4-0", XTrimLimitDisabled, "DELREF")
			},
			want: []interface{}{"xtrim", "stream", "minid", "~", "4-0", "limit", int64(0), "DELREF"},
		},
		{
			name: "maxlen_exact_mode_never_emits_limit",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenMode(ctx, "stream", 100, "KEEPREF") },
			want: []interface{}{"xtrim", "stream", "maxlen", "=", int64(100), "KEEPREF"},
		},
		{
			name: "minid_exact_mode_never_emits_limit",
			call: func(c cmdable) Cmder { return c.XTrimMinIDMode(ctx, "stream", "4-0", "DELREF") },
			want: []interface{}{"xtrim", "stream", "minid", "=", "4-0", "DELREF"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := tt.call(c)
			if cmd == nil {
				t.Fatalf("command builder returned nil")
			}
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}

func TestXAdd_TrimLimitArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		args *XAddArgs
		want []interface{}
	}{
		{
			name: "approx_limit_omitted",
			args: &XAddArgs{
				Stream: "stream",
				MaxLen: 100,
				Approx: true,
				ID:     "1-0",
				Values: []string{"k", "v"},
			},
			want: []interface{}{"xadd", "stream", "maxlen", "~", int64(100), "1-0", "k", "v"},
		},
		{
			name: "approx_positive_limit",
			args: &XAddArgs{
				Stream: "stream",
				MaxLen: 100,
				Approx: true,
				Limit:  1000,
				ID:     "1-0",
				Values: []string{"k", "v"},
			},
			want: []interface{}{"xadd", "stream", "maxlen", "~", int64(100), "limit", int64(1000), "1-0", "k", "v"},
		},
		{
			name: "approx_limit_disabled",
			args: &XAddArgs{
				Stream: "stream",
				MaxLen: 100,
				Approx: true,
				Limit:  XTrimLimitDisabled,
				ID:     "1-0",
				Values: []string{"k", "v"},
			},
			want: []interface{}{"xadd", "stream", "maxlen", "~", int64(100), "limit", int64(0), "1-0", "k", "v"},
		},
		{
			name: "minid_approx_limit_disabled",
			args: &XAddArgs{
				Stream: "stream",
				MinID:  "4-0",
				Approx: true,
				Limit:  XTrimLimitDisabled,
				ID:     "5-0",
				Values: []string{"k", "v"},
			},
			want: []interface{}{"xadd", "stream", "minid", "~", "4-0", "limit", int64(0), "5-0", "k", "v"},
		},
		{
			name: "exact_zero_limit_omitted",
			args: &XAddArgs{
				Stream: "stream",
				MaxLen: 100,
				ID:     "1-0",
				Values: []string{"k", "v"},
			},
			want: []interface{}{"xadd", "stream", "maxlen", "=", int64(100), "1-0", "k", "v"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := c.XAdd(ctx, tt.args)
			if cmd == nil {
				t.Fatalf("XAdd returned nil")
			}
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}

// These tests assert the argument lists built by XREAD for the MAXCOUNT and
// MAXSIZE options (Redis >= 8.10) without dispatching to a server:
//   - both default to unset and emit no token when zero;
//   - when set they are emitted in canonical order, after COUNT and before
//     BLOCK, and before the STREAMS keys;
//   - the first-key position (used for cluster routing) accounts for the new
//     tokens, since they appear before STREAMS.
func TestXRead_MaxArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		args    *XReadArgs
		want    []interface{}
		wantPos int8
	}{
		{
			name: "no_max_options",
			args: &XReadArgs{Streams: []string{"s1", "0"}, Block: -1},
			want: []interface{}{"xread", "streams", "s1", "0"},
			// keyPos: 1 (xread) + 1 (streams) = 2
			wantPos: 2,
		},
		{
			name: "maxcount_only",
			args: &XReadArgs{Streams: []string{"s1", "s2", "0", "0"}, MaxCount: 80, Block: -1},
			want: []interface{}{"xread", "maxcount", int64(80), "streams", "s1", "s2", "0", "0"},
			// keyPos: 1 + 2 (maxcount) + 1 (streams) = 4
			wantPos: 4,
		},
		{
			name: "maxsize_only",
			args: &XReadArgs{Streams: []string{"s1", "0"}, MaxSize: 65536, Block: -1},
			want: []interface{}{"xread", "maxsize", int64(65536), "streams", "s1", "0"},
			// keyPos: 1 + 2 (maxsize) + 1 (streams) = 4
			wantPos: 4,
		},
		{
			name: "count_maxcount_maxsize_block",
			args: &XReadArgs{
				Streams:  []string{"s1", "s2", "0", "0"},
				Count:    50,
				MaxCount: 80,
				MaxSize:  65536,
				Block:    5 * time.Second,
			},
			want: []interface{}{
				"xread", "count", int64(50), "maxcount", int64(80), "maxsize", int64(65536),
				"block", int64(5000), "streams", "s1", "s2", "0", "0",
			},
			// keyPos: 1 + 2 (count) + 2 (maxcount) + 2 (maxsize) + 2 (block) + 1 (streams) = 10
			wantPos: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := c.XRead(ctx, tt.args)
			if cmd == nil {
				t.Fatalf("XRead returned nil")
			}
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
			if got := cmd.firstKeyPos(); got != tt.wantPos {
				t.Errorf("firstKeyPos mismatch: got %d, want %d", got, tt.wantPos)
			}
		})
	}
}

// These tests assert how XREAD places the stream IDs after the keys:
//   - IDs sends one ID per stream, in order;
//   - ID sends the same ID for every stream, as before;
//   - IDs takes precedence over ID, and an empty IDs falls back to ID.
func TestXRead_IDsArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		args    *XReadArgs
		want    []interface{}
		wantPos int8
	}{
		{
			name:    "ids_one_per_stream",
			args:    &XReadArgs{Streams: []string{"s1", "s2"}, IDs: []string{"5-0", "0"}, Block: -1},
			want:    []interface{}{"xread", "streams", "s1", "s2", "5-0", "0"},
			wantPos: 2,
		},
		{
			name: "ids_with_count_and_block",
			args: &XReadArgs{
				Streams: []string{"s1", "s2"},
				IDs:     []string{"5-0", "0"},
				Count:   10,
				Block:   time.Second,
			},
			want: []interface{}{
				"xread", "count", int64(10), "block", int64(1000), "streams", "s1", "s2", "5-0", "0",
			},
			// keyPos: 1 + 2 (count) + 2 (block) + 1 (streams) = 6
			wantPos: 6,
		},
		{
			name:    "id_for_every_stream",
			args:    &XReadArgs{Streams: []string{"s1", "s2"}, ID: "0", Block: -1},
			want:    []interface{}{"xread", "streams", "s1", "s2", "0", "0"},
			wantPos: 2,
		},
		{
			name:    "ids_take_precedence_over_id",
			args:    &XReadArgs{Streams: []string{"s1", "s2"}, ID: "$", IDs: []string{"5-0", "0"}, Block: -1},
			want:    []interface{}{"xread", "streams", "s1", "s2", "5-0", "0"},
			wantPos: 2,
		},
		{
			name:    "empty_ids_falls_back_to_id",
			args:    &XReadArgs{Streams: []string{"s1", "s2"}, ID: "$", IDs: []string{}, Block: -1},
			want:    []interface{}{"xread", "streams", "s1", "s2", "$", "$"},
			wantPos: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := c.XRead(ctx, tt.args)
			if cmd == nil {
				t.Fatalf("XRead returned nil")
			}
			if err := cmd.Err(); err != nil {
				t.Fatalf("XRead returned error: %v", err)
			}
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
			if got := cmd.firstKeyPos(); got != tt.wantPos {
				t.Errorf("firstKeyPos mismatch: got %d, want %d", got, tt.wantPos)
			}
		})
	}
}

// XREAD must not send the command when IDs does not have one ID per stream,
// including when the IDs are also written inline in Streams.
func TestXRead_IDsLengthMismatch(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		args *XReadArgs
	}{
		{
			name: "fewer_ids_than_streams",
			args: &XReadArgs{Streams: []string{"s1", "s2"}, IDs: []string{"0"}, Block: -1},
		},
		{
			name: "more_ids_than_streams",
			args: &XReadArgs{Streams: []string{"s1"}, IDs: []string{"0", "0"}, Block: -1},
		},
		{
			name: "ids_with_inline_stream_ids",
			args: &XReadArgs{Streams: []string{"s1", "s2", "0", "0"}, IDs: []string{"0", "0"}, Block: -1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := c.XRead(ctx, tt.args)
			if cmd == nil {
				t.Fatalf("XRead returned nil")
			}
			want := "redis: XRead IDs length must match Streams length"
			if err := cmd.Err(); err == nil || err.Error() != want {
				t.Errorf("error mismatch: got %v, want %q", err, want)
			}
			if captured == nil {
				t.Errorf("failed command was not reported to the process hook")
			}
		})
	}
}

// These tests assert the argument lists built by XREADGROUP for the MAXCOUNT and
// MAXSIZE options (Redis >= 8.10), including their interaction with the existing
// NOACK and CLAIM options and the first-key position used for cluster routing.
func TestXReadGroup_MaxArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		args    *XReadGroupArgs
		want    []interface{}
		wantPos int8
	}{
		{
			name: "no_max_options",
			args: &XReadGroupArgs{Group: "g", Consumer: "c", Streams: []string{"s1", ">"}, Block: -1},
			want: []interface{}{"xreadgroup", "group", "g", "c", "streams", "s1", ">"},
			// keyPos: 4 (group/consumer) + 1 (streams) = 5
			wantPos: 5,
		},
		{
			name: "maxcount_only",
			args: &XReadGroupArgs{Group: "g", Consumer: "c", Streams: []string{"s1", ">"}, MaxCount: 80, Block: -1},
			want: []interface{}{"xreadgroup", "group", "g", "c", "maxcount", int64(80), "streams", "s1", ">"},
			// keyPos: 4 + 2 (maxcount) + 1 (streams) = 7
			wantPos: 7,
		},
		{
			name: "all_options",
			args: &XReadGroupArgs{
				Group:    "g",
				Consumer: "c",
				Streams:  []string{"s1", "s2", ">", ">"},
				Count:    50,
				MaxCount: 80,
				MaxSize:  65536,
				Block:    5 * time.Second,
				NoAck:    true,
				Claim:    30 * time.Second,
			},
			want: []interface{}{
				"xreadgroup", "group", "g", "c", "count", int64(50), "maxcount", int64(80),
				"maxsize", int64(65536), "block", int64(5000), "noack", "claim", int64(30000),
				"streams", "s1", "s2", ">", ">",
			},
			// keyPos: 4 + 2 (count) + 2 (maxcount) + 2 (maxsize) + 2 (block) + 1 (noack) + 2 (claim) + 1 (streams) = 16
			wantPos: 16,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)
			cmd := c.XReadGroup(ctx, tt.args)
			if cmd == nil {
				t.Fatalf("XReadGroup returned nil")
			}
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
			if got := cmd.firstKeyPos(); got != tt.wantPos {
				t.Errorf("firstKeyPos mismatch: got %d, want %d", got, tt.wantPos)
			}
		})
	}
}

// A positive duration below one millisecond must not be sent as 0: for BLOCK
// and WAIT a zero timeout means "wait forever", and for the idle-time
// arguments it means "any entry". These builders round it up to 1ms like the
// other millisecond arguments do (formatMs).
func TestSubMillisecondDurationArgs(t *testing.T) {
	ctx := context.Background()
	const subMs = 500 * time.Microsecond

	tests := []struct {
		name string
		call func(c cmdable) Cmder
		want []interface{}
	}{
		{
			name: "xread_block",
			call: func(c cmdable) Cmder {
				return c.XRead(ctx, &XReadArgs{Streams: []string{"stream", "$"}, Block: subMs})
			},
			want: []interface{}{"xread", "block", int64(1), "streams", "stream", "$"},
		},
		{
			name: "xread_block_zero_still_blocks_forever",
			call: func(c cmdable) Cmder {
				return c.XRead(ctx, &XReadArgs{Streams: []string{"stream", "$"}, Block: 0})
			},
			want: []interface{}{"xread", "block", int64(0), "streams", "stream", "$"},
		},
		{
			name: "xread_block_whole_milliseconds",
			call: func(c cmdable) Cmder {
				return c.XRead(ctx, &XReadArgs{Streams: []string{"stream", "$"}, Block: 2500 * time.Microsecond})
			},
			want: []interface{}{"xread", "block", int64(2), "streams", "stream", "$"},
		},
		{
			name: "xreadgroup_block_and_claim",
			call: func(c cmdable) Cmder {
				return c.XReadGroup(ctx, &XReadGroupArgs{
					Group: "group", Consumer: "consumer", Streams: []string{"stream", ">"},
					Block: subMs, Claim: subMs,
				})
			},
			want: []interface{}{
				"xreadgroup", "group", "group", "consumer",
				"block", int64(1), "claim", int64(1), "streams", "stream", ">",
			},
		},
		{
			name: "xclaim_min_idle",
			call: func(c cmdable) Cmder {
				return c.XClaim(ctx, &XClaimArgs{
					Stream: "stream", Group: "group", Consumer: "consumer",
					MinIdle: subMs, Messages: []string{"1-0"},
				})
			},
			want: []interface{}{"xclaim", "stream", "group", "consumer", int64(1), "1-0"},
		},
		{
			name: "xclaimjustid_min_idle",
			call: func(c cmdable) Cmder {
				return c.XClaimJustID(ctx, &XClaimArgs{
					Stream: "stream", Group: "group", Consumer: "consumer",
					MinIdle: subMs, Messages: []string{"1-0"},
				})
			},
			want: []interface{}{"xclaim", "stream", "group", "consumer", int64(1), "1-0", "justid"},
		},
		{
			name: "wait_timeout",
			call: func(c cmdable) Cmder { return c.Wait(ctx, 1, subMs) },
			want: []interface{}{"wait", 1, int64(1)},
		},
		{
			name: "waitaof_timeout",
			call: func(c cmdable) Cmder { return c.WaitAOF(ctx, 1, 1, subMs) },
			want: []interface{}{"waitAOF", 1, 1, int64(1)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			cmd := tt.call(captureCmdable(&captured))
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}

func TestStreamOptionalModeArgs(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		call func(c cmdable) Cmder
		want []interface{}
	}{
		{
			name: "xackdel_empty_mode_omitted",
			call: func(c cmdable) Cmder { return c.XAckDel(ctx, "stream", "group", "", "1-0", "2-0") },
			want: []interface{}{"xackdel", "stream", "group", "ids", 2, "1-0", "2-0"},
		},
		{
			name: "xackdel_with_mode",
			call: func(c cmdable) Cmder { return c.XAckDel(ctx, "stream", "group", "KEEPREF", "1-0") },
			want: []interface{}{"xackdel", "stream", "group", "KEEPREF", "ids", 1, "1-0"},
		},
		{
			name: "xdelex_empty_mode_omitted",
			call: func(c cmdable) Cmder { return c.XDelEx(ctx, "stream", "", "1-0", "2-0") },
			want: []interface{}{"xdelex", "stream", "ids", 2, "1-0", "2-0"},
		},
		{
			name: "xdelex_with_mode",
			call: func(c cmdable) Cmder { return c.XDelEx(ctx, "stream", "DELREF", "1-0") },
			want: []interface{}{"xdelex", "stream", "DELREF", "ids", 1, "1-0"},
		},
		{
			name: "xtrim_maxlen_mode_empty_omitted",
			call: func(c cmdable) Cmder { return c.XTrimMaxLenMode(ctx, "stream", 100, "") },
			want: []interface{}{"xtrim", "stream", "maxlen", "=", int64(100)},
		},
		{
			name: "xtrim_minid_approx_mode_empty_omitted",
			call: func(c cmdable) Cmder { return c.XTrimMinIDApproxMode(ctx, "stream", "4-0", 10, "") },
			want: []interface{}{"xtrim", "stream", "minid", "~", "4-0", "limit", int64(10)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			cmd := tt.call(captureCmdable(&captured))
			if !reflect.DeepEqual(cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", cmd.Args(), tt.want)
			}
		})
	}
}
