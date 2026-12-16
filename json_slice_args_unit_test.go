package redis

import (
	"context"
	"reflect"
	"testing"
)

// The JSON array builders take a variadic list of values. A single slice of
// values must be expanded into its elements, as it is for the other variadic
// builders (Bloom/CF/CMS, FCall, HSet, ...). Sent as one argument, the slice
// cannot be marshalled and the command fails before it reaches the server.
func TestJSONListCommandsExpandSliceArgs(t *testing.T) {
	ctx := context.Background()
	var captured Cmder
	c := captureCmdable(&captured)

	tests := []struct {
		name string
		cmd  Cmder
		want []interface{}
	}{
		{
			name: "JSONArrAppend []string",
			cmd:  c.JSONArrAppend(ctx, "k", "$.a", []string{"1", "2"}),
			want: []interface{}{"JSON.ARRAPPEND", "k", "$.a", "1", "2"},
		},
		{
			name: "JSONArrAppend []interface{}",
			cmd:  c.JSONArrAppend(ctx, "k", "$.a", []interface{}{1, 2}),
			want: []interface{}{"JSON.ARRAPPEND", "k", "$.a", 1, 2},
		},
		{
			name: "JSONArrInsert []string",
			cmd:  c.JSONArrInsert(ctx, "k", "$.a", 0, []string{"1", "2"}),
			want: []interface{}{"JSON.ARRINSERT", "k", "$.a", int64(0), "1", "2"},
		},
		{
			name: "JSONArrInsert []interface{}",
			cmd:  c.JSONArrInsert(ctx, "k", "$.a", 1, []interface{}{"{\"x\":1}", 2}),
			want: []interface{}{"JSON.ARRINSERT", "k", "$.a", int64(1), "{\"x\":1}", 2},
		},
		{
			name: "JSONMSet []interface{}",
			cmd:  c.JSONMSet(ctx, []interface{}{"k1", "$", 1, "k2", "$", "{\"a\":2}"}),
			want: []interface{}{"JSON.MSET", "k1", "$", 1, "k2", "$", "{\"a\":2}"},
		},
		{
			name: "JSONMSet []string",
			cmd:  c.JSONMSet(ctx, []string{"k", "$", "1"}),
			want: []interface{}{"JSON.MSET", "k", "$", "1"},
		},
		{
			name: "JSONArrAppend variadic unchanged",
			cmd:  c.JSONArrAppend(ctx, "k", "$.a", 1, 2),
			want: []interface{}{"JSON.ARRAPPEND", "k", "$.a", 1, 2},
		},
		{
			name: "JSONArrAppend nil element unchanged",
			cmd:  c.JSONArrAppend(ctx, "k", "$.a", nil),
			want: []interface{}{"JSON.ARRAPPEND", "k", "$.a", nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !reflect.DeepEqual(tt.cmd.Args(), tt.want) {
				t.Errorf("args mismatch\n got: %#v\nwant: %#v", tt.cmd.Args(), tt.want)
			}
		})
	}
}
