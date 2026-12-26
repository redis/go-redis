package redis

import (
	"context"
	"math/big"
	"reflect"
	"testing"
)

// A clone must own every value in its reply, also the values nested inside a
// slice or a map. A change in the clone must not show up in the original.
func TestCloneCopiesNestedReplyValues(t *testing.T) {
	ctx := context.Background()

	nested := func() []interface{} {
		return []interface{}{"a", []interface{}{"b"}}
	}

	t.Run("Cmd", func(t *testing.T) {
		cmd := NewCmd(ctx)
		cmd.SetVal(nested())
		assertNestedSliceCopy(t, cmd.Clone().(*Cmd).Val(), cmd.Val())
	})

	t.Run("Cmd []byte", func(t *testing.T) {
		orig := []byte("abc")
		cmd := NewCmd(ctx)
		cmd.SetVal(orig)
		clone := cmd.Clone().(*Cmd)
		clone.Val().([]byte)[0] = 'z'
		if got := string(orig); got != "abc" {
			t.Fatalf("changing the clone changed the original: got %q, want %q", got, "abc")
		}
	})

	t.Run("Cmd big.Int", func(t *testing.T) {
		orig := big.NewInt(42)
		cmd := NewCmd(ctx)
		cmd.SetVal([]interface{}{orig})
		clone := cmd.Clone().(*Cmd)
		clone.Val().([]interface{})[0].(*big.Int).SetInt64(7)
		if got := orig.Int64(); got != 42 {
			t.Fatalf("changing the clone changed the original: got %d, want 42", got)
		}
	})

	t.Run("SliceCmd", func(t *testing.T) {
		cmd := NewSliceCmd(ctx)
		cmd.SetVal(nested())
		assertNestedSliceCopy(t, cmd.Clone().(*SliceCmd).Val(), cmd.Val())
	})

	t.Run("JSONSliceCmd", func(t *testing.T) {
		cmd := NewJSONSliceCmd(ctx)
		cmd.SetVal(nested())
		assertNestedSliceCopy(t, cmd.Clone().(*JSONSliceCmd).Val(), cmd.Val())
	})

	t.Run("MapStringInterfaceCmd", func(t *testing.T) {
		cmd := NewMapStringInterfaceCmd(ctx)
		cmd.SetVal(map[string]interface{}{"k": nested()})
		clone := cmd.Clone().(*MapStringInterfaceCmd)
		assertNestedSliceCopy(t, clone.Val()["k"], cmd.Val()["k"])
	})

	t.Run("MapMapStringInterfaceCmd", func(t *testing.T) {
		cmd := NewMapMapStringInterfaceCmd(ctx)
		cmd.SetVal(map[string]interface{}{
			"k": map[interface{}]interface{}{"n": nested()},
		})
		clone := cmd.Clone().(*MapMapStringInterfaceCmd)

		cloneInner, ok := clone.Val()["k"].(map[interface{}]interface{})
		if !ok {
			t.Fatalf("clone value = %#v, want a map", clone.Val()["k"])
		}
		origInner, ok := cmd.Val()["k"].(map[interface{}]interface{})
		if !ok {
			t.Fatalf("original value = %#v, want a map", cmd.Val()["k"])
		}
		assertNestedSliceCopy(t, cloneInner["n"], origInner["n"])
	})

	t.Run("MapStringInterfaceSliceCmd", func(t *testing.T) {
		cmd := NewMapStringInterfaceSliceCmd(ctx)
		cmd.SetVal([]map[string]interface{}{{"k": nested()}})
		clone := cmd.Clone().(*MapStringInterfaceSliceCmd)
		assertNestedSliceCopy(t, clone.Val()[0]["k"], cmd.Val()[0]["k"])
	})

	t.Run("MapStringSliceInterfaceCmd", func(t *testing.T) {
		cmd := NewMapStringSliceInterfaceCmd(ctx)
		cmd.SetVal(map[string][]interface{}{"k": nested()})
		clone := cmd.Clone().(*MapStringSliceInterfaceCmd)
		assertNestedSliceCopy(t, clone.Val()["k"], cmd.Val()["k"])
	})

	t.Run("JSONCmd", func(t *testing.T) {
		cmd := newJSONCmd(ctx, "key")
		cmd.SetVal(`{"a":["a",["b"]]}`)
		origExpanded, err := cmd.Expanded()
		if err != nil {
			t.Fatalf("Expanded() error: %v", err)
		}

		cloneExpanded, err := cmd.Clone().(*JSONCmd).Expanded()
		if err != nil {
			t.Fatalf("Expanded() on the clone error: %v", err)
		}

		assertNestedSliceCopy(t,
			cloneExpanded.(map[string]interface{})["a"],
			origExpanded.(map[string]interface{})["a"],
		)
	})
}

// A null reply must stay nil in the clone, so that it does not look like an
// empty reply.
func TestCloneKeepsNilRepliesNil(t *testing.T) {
	ctx := context.Background()

	if got := NewSliceCmd(ctx).Clone().(*SliceCmd).Val(); got != nil {
		t.Fatalf("SliceCmd clone of a nil reply: got %#v, want nil", got)
	}
	if got := NewJSONSliceCmd(ctx).Clone().(*JSONSliceCmd).Val(); got != nil {
		t.Fatalf("JSONSliceCmd clone of a nil reply: got %#v, want nil", got)
	}
	if got := NewCmd(ctx).Clone().(*Cmd).Val(); got != nil {
		t.Fatalf("Cmd clone of a nil reply: got %#v, want nil", got)
	}
}

// assertNestedSliceCopy checks that cloneVal is equal to origVal, then changes
// the value two levels deep in the clone and checks that origVal keeps "b".
func assertNestedSliceCopy(t *testing.T, cloneVal, origVal interface{}) {
	t.Helper()

	cloneSlice, ok := cloneVal.([]interface{})
	if !ok {
		t.Fatalf("clone value = %#v, want a slice", cloneVal)
	}
	origSlice, ok := origVal.([]interface{})
	if !ok {
		t.Fatalf("original value = %#v, want a slice", origVal)
	}
	if !reflect.DeepEqual(cloneSlice, origSlice) {
		t.Fatalf("clone value = %#v, want %#v", cloneSlice, origSlice)
	}

	cloneSlice[1].([]interface{})[0] = "changed"

	if got := origSlice[1].([]interface{})[0]; got != "b" {
		t.Fatalf("changing the clone changed the original: got %#v, want %q", got, "b")
	}
}
