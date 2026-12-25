package redis

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// textAndBinaryID has a text and a binary form but no MarshalJSON, like most
// UUID types. JSON needs the text form.
type textAndBinaryID struct{}

func (textAndBinaryID) MarshalText() ([]byte, error)   { return []byte("id-1"), nil }
func (textAndBinaryID) MarshalBinary() ([]byte, error) { return []byte{0xff, 0x01}, nil }

// JSONMSetArgs must send the same JSON text as JSONSet. The RESP writer knows
// nothing about JSON: it sends true as 1 and rejects structs, maps and slices.
func TestJSONMSetArgsMarshalsValues(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name  string
		value interface{}
		want  string
	}{
		{name: "true", value: true, want: "true"},
		{name: "false", value: false, want: "false"},
		{name: "nil", value: nil, want: "null"},
		{name: "struct", value: struct {
			A int `json:"a"`
		}{A: 1}, want: `{"a":1}`},
		{name: "map", value: map[string]interface{}{"a": true}, want: `{"a":true}`},
		{name: "slice", value: []int{1, 2}, want: `[1,2]`},
		{name: "time", value: time.Unix(0, 0).UTC(), want: `"1970-01-01T00:00:00Z"`},
		{name: "text and binary marshaler", value: textAndBinaryID{}, want: `"id-1"`},
		{name: "float32", value: float32(0.1), want: "0.1"},
		{name: "int", value: 2, want: "2"},
		{name: "string", value: `{"a":1}`, want: `{"a":1}`},
		{name: "bytes", value: []byte(`[1]`), want: `[1]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured Cmder
			c := captureCmdable(&captured)

			set := c.JSONSet(ctx, "k1", "$", tt.value)
			if err := set.Err(); err != nil {
				t.Fatal(err)
			}
			if got := set.Args()[3]; got != tt.want {
				t.Fatalf("JSONSet sends %q, want %q", got, tt.want)
			}

			mset := c.JSONMSetArgs(ctx, []JSONSetArgs{
				{Key: "k1", Path: "$", Value: tt.value},
				{Key: "k2", Path: "$.b", Value: "0"},
			})
			if err := mset.Err(); err != nil {
				t.Fatal(err)
			}
			if captured != mset {
				t.Fatal("JSONMSetArgs did not dispatch the command")
			}

			var got, want bytes.Buffer
			if err := proto.NewWriter(&got).WriteArgs(mset.Args()); err != nil {
				t.Fatal(err)
			}
			wantArgs := []interface{}{"JSON.MSET", "k1", "$", set.Args()[3], "k2", "$.b", "0"}
			if err := proto.NewWriter(&want).WriteArgs(wantArgs); err != nil {
				t.Fatal(err)
			}
			if got.String() != want.String() {
				t.Errorf("sent %q, want %q", got.String(), want.String())
			}
		})
	}
}

func TestJSONMSetArgsMarshalError(t *testing.T) {
	var captured Cmder
	cmd := captureCmdable(&captured).JSONMSetArgs(context.Background(), []JSONSetArgs{
		{Key: "k", Path: "$", Value: make(chan int)},
	})
	if cmd.Err() == nil {
		t.Error("Err() = nil, want a marshal error")
	}
	if captured != nil {
		t.Error("JSONMSetArgs sent a command whose value cannot be marshaled")
	}
}
