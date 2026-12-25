package redis

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
)

// A zero MatchDigest cannot be told apart from an unset one, so SetArgs and
// DelExArgs must fail without sending the command.
func TestDigestConditionRejectsZeroDigest(t *testing.T) {
	ctx := context.Background()
	dials := 0
	c := NewClient(&Options{
		Addr: "127.0.0.1:1",
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			dials++
			return nil, errors.New("unexpected dial")
		},
	})
	t.Cleanup(func() { _ = c.Close() })

	cases := []struct {
		name string
		run  func() error
	}{
		{"SetArgs IFDEQ GET", func() error { return c.SetArgs(ctx, "k", "v", SetArgs{Mode: "IFDEQ", Get: true}).Err() }},
		{"SetArgs IFDNE", func() error { return c.SetArgs(ctx, "k", "v", SetArgs{Mode: "IFDNE"}).Err() }},
		{"DelExArgs IFDEQ", func() error { return c.DelExArgs(ctx, "k", DelExArgs{Mode: "IFDEQ"}).Err() }},
		{"DelExArgs ifdne", func() error { return c.DelExArgs(ctx, "k", DelExArgs{Mode: "ifdne"}).Err() }},
		{"SetArgs IfDEq", func() error { return c.SetArgs(ctx, "k", "v", SetArgs{Mode: "IfDEq"}).Err() }},
		{"DelExArgs IfDNe", func() error { return c.DelExArgs(ctx, "k", DelExArgs{Mode: "IfDNe"}).Err() }},
	}
	for _, tc := range cases {
		if err := tc.run(); !errors.Is(err, errZeroMatchDigest) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, errZeroMatchDigest)
		}
	}
	if dials != 0 {
		t.Errorf("validation failure dialed %d times, want 0", dials)
	}
}

func TestDigestConditionSendsNonZeroDigest(t *testing.T) {
	ctx := context.Background()
	var got Cmder
	c := cmdable(func(_ context.Context, cmd Cmder) error { got = cmd; return nil })

	c.SetArgs(ctx, "k", "v", SetArgs{Mode: "IFDEQ", MatchDigest: 1, Get: true})
	if want := []interface{}{"set", "k", "v", "IFDEQ", "0000000000000001", "get"}; !reflect.DeepEqual(got.Args(), want) {
		t.Errorf("SetArgs: args = %v, want %v", got.Args(), want)
	}
	c.DelExArgs(ctx, "k", DelExArgs{Mode: "IFDNE", MatchDigest: 1})
	if want := []interface{}{"delex", "k", "IFDNE", "0000000000000001"}; !reflect.DeepEqual(got.Args(), want) {
		t.Errorf("DelExArgs: args = %v, want %v", got.Args(), want)
	}
}

func TestMixedCaseMatchConditions(t *testing.T) {
	ctx := context.Background()
	var captured Cmder
	c := captureCmdable(&captured)
	for _, tt := range []struct {
		mode string
		want string
	}{
		{"IfEq", "old"},
		{"IfNe", "old"},
		{"IfDEq", "0000000000000001"},
		{"IfDNe", "0000000000000001"},
	} {
		t.Run(tt.mode, func(t *testing.T) {
			set := c.SetArgs(ctx, "k", "v", SetArgs{Mode: tt.mode, MatchValue: "old", MatchDigest: 1, Get: true})
			if want := []interface{}{"set", "k", "v", tt.mode, tt.want, "get"}; !reflect.DeepEqual(set.Args(), want) {
				t.Errorf("SetArgs: args = %v, want %v", set.Args(), want)
			}
			del := c.DelExArgs(ctx, "k", DelExArgs{Mode: tt.mode, MatchValue: "old", MatchDigest: 1})
			if want := []interface{}{"delex", "k", tt.mode, tt.want}; !reflect.DeepEqual(del.Args(), want) {
				t.Errorf("DelExArgs: args = %v, want %v", del.Args(), want)
			}
		})
	}
}
