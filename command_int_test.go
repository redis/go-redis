package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestIntCmdUint64(t *testing.T) {
	for _, n := range []int64{math.MinInt64, -1, 0, 42, math.MaxInt64} {
		s := strconv.FormatInt(n, 10)
		cmd := NewIntCmd(t.Context(), "decr", "counter")
		if err := cmd.readReply(proto.NewReader(strings.NewReader(":" + s + "\r\n"))); err != nil {
			t.Fatal(err)
		}

		got, err := cmd.Uint64()
		want, wantErr := strconv.ParseUint(s, 10, 64)
		if got != want || fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Errorf("Uint64() for %s = %v, %v; want %v, %v", s, got, err, want, wantErr)
		}
		if val, err := cmd.Result(); val != n || err != nil {
			t.Errorf("Result() after Uint64() = %v, %v; want %v, nil", val, err, n)
		}
	}

	if _, err := NewIntResult(-1, Nil).Uint64(); err != Nil {
		t.Errorf("Uint64() error = %v, want %v", err, Nil)
	}
}

// An integer reply that does not fit in an int, which happens where int is 32
// bits, must give Cmd.Int the range error it gives for the same number in a
// bulk string, not a truncated value.
func TestCmdIntFromIntegerReplyOutOfRange(t *testing.T) {
	read := func(t *testing.T, reply string) *Cmd {
		t.Helper()
		cmd := NewCmd(context.Background())
		if err := cmd.readReply(proto.NewReader(strings.NewReader(reply))); err != nil {
			t.Fatalf("readReply(%q): %v", reply, err)
		}
		return cmd
	}

	for _, n := range []int64{
		math.MaxInt32, math.MinInt32,
		math.MaxInt32 + 1, math.MinInt32 - 1,
		math.MaxInt64, math.MinInt64,
	} {
		s := strconv.FormatInt(n, 10)
		integer := ":" + s + "\r\n"
		bulk := "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n"

		got, err := read(t, integer).Int()
		want, wantErr := read(t, bulk).Int()
		if got != want || fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Errorf("Int() for %q = %v, %v; want %v, %v", integer, got, err, want, wantErr)
		}
		if int64(int(n)) != n && !errors.Is(err, strconv.ErrRange) {
			t.Errorf("Int() for %q = %v, %v; want strconv.ErrRange", integer, got, err)
		}
	}
}
