package redis

import (
	"context"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// Changing what is nested in the reply of a clone must not change the original.
func TestCloneCopiesNestedReplies(t *testing.T) {
	ctx := context.Background()
	nested := func() []interface{} {
		return []interface{}{
			"a",
			nil,
			[]interface{}{"b", []interface{}{"c"}},
			map[interface{}]interface{}{"k": []interface{}{"d"}},
			map[string]interface{}{"k": []interface{}{"e"}},
			big.NewInt(7),
			[]byte("f"),
		}
	}
	change := func(reply []interface{}) {
		reply[2].([]interface{})[1].([]interface{})[0] = "changed"
		reply[3].(map[interface{}]interface{})["k"].([]interface{})[0] = "changed"
		reply[4].(map[string]interface{})["k"].([]interface{})[0] = "changed"
		reply[5].(*big.Int).SetInt64(8)
		reply[6].([]byte)[0] = 'z'
	}

	tests := []struct {
		name  string
		build func() Cmder
		val   func(Cmder) interface{}
		reply func(Cmder) []interface{}
	}{
		{
			name:  "Cmd",
			build: func() Cmder { c := NewCmd(ctx); c.SetVal(nested()); return c },
			val:   func(c Cmder) interface{} { return c.(*Cmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*Cmd).Val().([]interface{}) },
		},
		{
			name:  "SliceCmd",
			build: func() Cmder { c := NewSliceCmd(ctx); c.SetVal(nested()); return c },
			val:   func(c Cmder) interface{} { return c.(*SliceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*SliceCmd).Val() },
		},
		{
			name:  "JSONSliceCmd",
			build: func() Cmder { c := NewJSONSliceCmd(ctx); c.SetVal(nested()); return c },
			val:   func(c Cmder) interface{} { return c.(*JSONSliceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*JSONSliceCmd).Val() },
		},
		{
			name: "MapStringInterfaceCmd",
			build: func() Cmder {
				c := NewMapStringInterfaceCmd(ctx)
				c.SetVal(map[string]interface{}{"f": nested()})
				return c
			},
			val:   func(c Cmder) interface{} { return c.(*MapStringInterfaceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*MapStringInterfaceCmd).Val()["f"].([]interface{}) },
		},
		{
			name: "MapMapStringInterfaceCmd",
			build: func() Cmder {
				c := NewMapMapStringInterfaceCmd(ctx)
				c.SetVal(map[string]interface{}{"f": nested()})
				return c
			},
			val:   func(c Cmder) interface{} { return c.(*MapMapStringInterfaceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*MapMapStringInterfaceCmd).Val()["f"].([]interface{}) },
		},
		{
			name: "MapStringInterfaceSliceCmd",
			build: func() Cmder {
				c := NewMapStringInterfaceSliceCmd(ctx)
				c.SetVal([]map[string]interface{}{{"f": nested()}, nil})
				return c
			},
			val:   func(c Cmder) interface{} { return c.(*MapStringInterfaceSliceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*MapStringInterfaceSliceCmd).Val()[0]["f"].([]interface{}) },
		},
		{
			name: "MapStringSliceInterfaceCmd",
			build: func() Cmder {
				c := NewMapStringSliceInterfaceCmd(ctx)
				c.SetVal(map[string][]interface{}{"f": nested(), "nil": nil})
				return c
			},
			val:   func(c Cmder) interface{} { return c.(*MapStringSliceInterfaceCmd).Val() },
			reply: func(c Cmder) []interface{} { return c.(*MapStringSliceInterfaceCmd).Val()["f"] },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := tt.build()
			clone := cmd.Clone()
			if got, want := tt.val(clone), tt.val(cmd); !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
			change(tt.reply(clone))
			if got, want := tt.val(cmd), tt.val(tt.build()); !reflect.DeepEqual(got, want) {
				t.Errorf("changing the clone changed the original: got %+v, want %+v", got, want)
			}
		})
	}
}

func TestCloneCopiesBytes(t *testing.T) {
	cmd := NewCmd(context.Background())
	cmd.SetVal([]byte("abc"))
	cmd.Clone().(*Cmd).Val().([]byte)[0] = 'z'
	if got := string(cmd.Val().([]byte)); got != "abc" {
		t.Errorf("changing the clone changed the original: got %q, want %q", got, "abc")
	}
}

func TestJSONCmdCloneCopiesExpanded(t *testing.T) {
	cmd := newJSONCmd(context.Background(), "json.get", "k")
	if err := cmd.readReply(proto.NewReader(strings.NewReader("*1\r\n*2\r\n:1\r\n*1\r\n$1\r\na\r\n"))); err != nil {
		t.Fatal(err)
	}
	want := cmd.Val()

	clone := cmd.Clone().(*JSONCmd)
	if got := clone.Val(); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	expanded, err := clone.Expanded()
	if err != nil {
		t.Fatal(err)
	}
	expanded.([]interface{})[0].([]interface{})[1].([]interface{})[0] = "changed"
	if got := cmd.Val(); got != want {
		t.Errorf("changing the clone changed the original: got %s, want %s", got, want)
	}
}

func TestCloneKeepsNaNKeys(t *testing.T) {
	reply := make(map[interface{}]interface{})
	for i := 0; i < 50; i++ {
		reply[math.NaN()] = i
	}
	cmd := NewCmd(context.Background())
	cmd.SetVal(reply)
	if got := len(cmd.Clone().(*Cmd).Val().(map[interface{}]interface{})); got != len(reply) {
		t.Errorf("got %d entries, want %d", got, len(reply))
	}
}

func TestCloneKeepsNilAndEmptyReplies(t *testing.T) {
	ctx := context.Background()

	slice := NewSliceCmd(ctx)
	if got := slice.Clone().(*SliceCmd).Val(); got != nil {
		t.Errorf("nil slice became %#v", got)
	}
	slice.SetVal([]interface{}{})
	if got := slice.Clone().(*SliceCmd).Val(); got == nil {
		t.Error("empty slice became nil")
	}

	m := NewMapStringInterfaceCmd(ctx)
	if got := m.Clone().(*MapStringInterfaceCmd).Val(); got != nil {
		t.Errorf("nil map became %#v", got)
	}
	m.SetVal(map[string]interface{}{})
	if got := m.Clone().(*MapStringInterfaceCmd).Val(); got == nil {
		t.Error("empty map became nil")
	}
}
