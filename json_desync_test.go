package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// A malformed array reply must surface the read error so the pooled connection
// is dropped by isBadConn. Before the fix JSONSliceCmd.readReply returned nil
// when rd.ReadReply() failed, so the failed read was reported as success and
// the connection went back to the pool in an indeterminate state, letting the
// next command read leftover bytes as its own reply.
func TestJSONSliceCmdReturnsReadError(t *testing.T) {
	// RESP2 array whose element is a malformed integer; ReadReply errors.
	reply := "*1\r\n:notanint\r\n"
	cmd := NewJSONSliceCmd(context.Background())
	rd := proto.NewReader(strings.NewReader(reply + "+NEXT\r\n"))
	if err := cmd.readReply(rd); err == nil {
		t.Fatalf("readReply() = nil, want error")
	}
}

// With RESP3, JSON.NUMINCRBY replies with an array that holds null for each
// match that is not a number. A null element must not fail the command.
func TestJSONCmdArrayWithNullElement(t *testing.T) {
	cmd := newJSONCmd(context.Background())
	rd := proto.NewReader(strings.NewReader("*4\r\n_\r\n_\r\n:7\r\n,3.5\r\n+NEXT\r\n"))
	if err := cmd.readReply(rd); err != nil {
		t.Fatalf("readReply() error = %v", err)
	}
	if got, want := cmd.Val(), "[null,null,7,3.5]"; got != want {
		t.Fatalf("Val() = %q, want %q", got, want)
	}
	if next, err := rd.ReadString(); err != nil || next != "NEXT" {
		t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
	}
}

// A legacy path (one that does not start with "$") gets a single value
// instead of an array with one value per match.
func TestIntPointerSliceCmdLegacyPathReply(t *testing.T) {
	tests := []struct {
		name  string
		reply string
		want  int64
	}{
		{name: "integer", reply: ":3\r\n", want: 3},
		{name: "toggle_true", reply: "$4\r\ntrue\r\n", want: 1},
		{name: "toggle_false", reply: "$5\r\nfalse\r\n", want: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := NewIntPointerSliceCmd(context.Background())
			rd := proto.NewReader(strings.NewReader(tc.reply + "+NEXT\r\n"))
			if err := cmd.readReply(rd); err != nil {
				t.Fatalf("readReply() error = %v", err)
			}
			if len(cmd.val) != 1 || cmd.val[0] == nil || *cmd.val[0] != tc.want {
				t.Fatalf("val = %v, want one element equal to %d", cmd.val, tc.want)
			}
			if next, err := rd.ReadString(); err != nil || next != "NEXT" {
				t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
			}
		})
	}

	t.Run("null", func(t *testing.T) {
		for _, reply := range []string{"$-1\r\n", "_\r\n"} {
			cmd := NewIntPointerSliceCmd(context.Background())
			rd := proto.NewReader(strings.NewReader(reply))
			if err := cmd.readReply(rd); err != Nil {
				t.Fatalf("readReply(%q) error = %v, want Nil", reply, err)
			}
		}
	})

	t.Run("unexpected_string", func(t *testing.T) {
		cmd := NewIntPointerSliceCmd(context.Background())
		rd := proto.NewReader(strings.NewReader("$3\r\nfoo\r\n"))
		if err := cmd.readReply(rd); err == nil {
			t.Fatal("readReply() = nil, want error")
		}
	})
}

// The JSON array commands reply to a legacy path with a single value instead
// of an array with one value per match.
func TestSliceCmdLegacyPathReply(t *testing.T) {
	ctx := context.Background()

	intCmd := NewIntSliceCmd(ctx)
	rd := proto.NewReader(strings.NewReader(":3\r\n+NEXT\r\n"))
	if err := intCmd.readReply(rd); err != nil {
		t.Fatalf("IntSliceCmd.readReply() error = %v", err)
	}
	if len(intCmd.val) != 1 || intCmd.val[0] != 3 {
		t.Fatalf("IntSliceCmd val = %v, want [3]", intCmd.val)
	}
	if next, err := rd.ReadString(); err != nil || next != "NEXT" {
		t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
	}

	strCmd := NewStringSliceCmd(ctx)
	rd = proto.NewReader(strings.NewReader("$1\r\n4\r\n+NEXT\r\n"))
	if err := strCmd.readReply(rd); err != nil {
		t.Fatalf("StringSliceCmd.readReply() error = %v", err)
	}
	if len(strCmd.val) != 1 || strCmd.val[0] != "4" {
		t.Fatalf("StringSliceCmd val = %v, want [4]", strCmd.val)
	}
	if next, err := rd.ReadString(); err != nil || next != "NEXT" {
		t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
	}

	// JSON.ARRPOP on an empty array replies with null.
	for _, reply := range []string{"$-1\r\n", "_\r\n"} {
		strCmd = NewStringSliceCmd(ctx)
		if err := strCmd.readReply(proto.NewReader(strings.NewReader(reply))); err != Nil {
			t.Fatalf("StringSliceCmd.readReply(%q) error = %v, want Nil", reply, err)
		}
	}
}

// With RESP2, JSON.TYPE with a legacy path replies with a single string.
func TestJSONSliceCmdLegacyPathReply(t *testing.T) {
	cmd := NewJSONSliceCmd(context.Background())
	rd := proto.NewReader(strings.NewReader("$5\r\narray\r\n+NEXT\r\n"))
	if err := cmd.readReply(rd); err != nil {
		t.Fatalf("readReply() error = %v", err)
	}
	if len(cmd.val) != 1 || cmd.val[0] != "array" {
		t.Fatalf("val = %v, want [array]", cmd.val)
	}
	if next, err := rd.ReadString(); err != nil || next != "NEXT" {
		t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
	}
}

// A command keeps the error of its previous attempt when it is sent again: a
// pipeline retry after a dropped connection, or a cluster MOVED/ASK redirect.
// readReply must read the new reply from the wire and ignore that stale error.
// Before the fix the JSON commands returned the stale error without reading,
// leaving their reply in the stream for the next command to read as its own.
func TestJSONCmdsReadReplyIgnoresStaleErr(t *testing.T) {
	staleErrs := map[string]error{
		"nil":   Nil,
		"moved": proto.ParseErrorReply([]byte("-MOVED 1 127.0.0.1:7001")),
		"eof":   io.EOF,
	}
	for name, stale := range staleErrs {
		t.Run("JSONCmd/"+name, func(t *testing.T) {
			cmd := newJSONCmd(context.Background(), "JSON.GET", "doc")
			cmd.SetErr(stale)
			rd := proto.NewReader(strings.NewReader("$7\r\n{\"a\":1}\r\n+NEXT\r\n"))
			if err := cmd.readReply(rd); err != nil {
				t.Fatalf("readReply() error = %v, want nil", err)
			}
			if got, want := cmd.val, `{"a":1}`; got != want {
				t.Fatalf("val = %q, want %q", got, want)
			}
			if next, err := rd.ReadString(); err != nil || next != "NEXT" {
				t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
			}
		})
		t.Run("JSONSliceCmd/"+name, func(t *testing.T) {
			cmd := NewJSONSliceCmd(context.Background(), "JSON.MGET", "k", "$")
			cmd.SetErr(stale)
			rd := proto.NewReader(strings.NewReader("*1\r\n$7\r\n{\"a\":1}\r\n+NEXT\r\n"))
			if err := cmd.readReply(rd); err != nil {
				t.Fatalf("readReply() error = %v, want nil", err)
			}
			if len(cmd.val) != 1 || cmd.val[0] != `{"a":1}` {
				t.Fatalf("val = %v, want [{\"a\":1}]", cmd.val)
			}
			if next, err := rd.ReadString(); err != nil || next != "NEXT" {
				t.Fatalf("next reply = %q, %v; reader is out of sync", next, err)
			}
		})
	}
}

// A missing key still reports Nil once the stale-error shortcut is gone: the
// null reply itself maps to Nil, in RESP2 and RESP3.
func TestJSONCmdMissingKeyIsNil(t *testing.T) {
	for _, reply := range []string{"$-1\r\n", "_\r\n"} {
		cmd := newJSONCmd(context.Background(), "JSON.GET", "missing")
		rd := proto.NewReader(strings.NewReader(reply + "+NEXT\r\n"))
		if err := cmd.readReply(rd); err != Nil {
			t.Fatalf("reply %q: readReply() error = %v, want Nil", reply, err)
		}
		if next, err := rd.ReadString(); err != nil || next != "NEXT" {
			t.Fatalf("reply %q: next reply = %q, %v; reader is out of sync", reply, next, err)
		}
	}
}

// End to end: the first connection drops mid-pipeline, so the pipeline is
// retried on a new connection with the JSON command still holding the error
// from the first attempt (Nil from its reply, or the EOF stamped on every
// command when the connection dropped before any reply). Every command must
// get its own reply on the retry.
func TestJSONPipelineRetryKeepsRepliesAligned(t *testing.T) {
	for _, tc := range []struct {
		name    string
		jsonGet string // reply to JSON.GET
		dropOn  string // command on which the first connection is dropped
	}{
		{"missing key, drop after JSON.GET", "$-1\r\n", "get"},
		{"existing key, drop before any reply", "$7\r\n{\"a\":1}\r\n", "json.get"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			var conns atomic.Int32
			go func() {
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					id := conns.Add(1)
					go serveTestRESPConn(c, func(command string) string {
						if id == 1 && command == tc.dropOn {
							_ = c.Close()
							return ""
						}
						switch command {
						case "json.get":
							return tc.jsonGet
						case "get":
							return "$5\r\nvalue\r\n"
						case "ping":
							return "+PONG\r\n"
						}
						return "-ERR unknown command\r\n"
					})
				}
			}()

			ctx := context.Background()
			client := NewClient(&Options{
				Addr:            ln.Addr().String(),
				Protocol:        2,
				DisableIdentity: true,
				PoolSize:        1,
				MaxRetries:      3,
				MinRetryBackoff: time.Millisecond,
				MaxRetryBackoff: 2 * time.Millisecond,
			})
			defer client.Close()

			pipe := client.Pipeline()
			jget := pipe.JSONGet(ctx, "doc")
			get := pipe.Get(ctx, "k")
			if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, Nil) {
				t.Fatalf("Exec() error = %v (conns dialed: %d)", err, conns.Load())
			}
			if v, err := get.Result(); err != nil || v != "value" {
				t.Fatalf("GET = %q, %v; want \"value\" (replies shifted)", v, err)
			}
			if tc.jsonGet == "$-1\r\n" {
				if err := jget.Err(); err != Nil {
					t.Fatalf("JSON.GET error = %v, want Nil", err)
				}
			} else if v, err := jget.Result(); err != nil || v != `{"a":1}` {
				t.Fatalf("JSON.GET = %q, %v; want {\"a\":1}", v, err)
			}
			if v, err := client.Ping(ctx).Result(); err != nil || v != "PONG" {
				t.Fatalf("PING = %q, %v; connection out of sync", v, err)
			}
		})
	}
}

func TestJSONCmdExpanded(t *testing.T) {
	cmd := newJSONCmd(context.Background(), "JSON.GET", "doc")
	for _, want := range []error{Nil, errors.New("WRONGTYPE")} {
		cmd.SetErr(want)
		if got, err := cmd.Expanded(); got != nil || err != want {
			t.Errorf("Expanded() = %v, %v, want nil, %v", got, err, want)
		}
	}

	// A stored JSON null is a successful reply, unlike a missing key.
	cmd.SetErr(nil)
	cmd.SetVal("null")
	if got, err := cmd.Expanded(); got != nil || err != nil {
		t.Errorf("Expanded() for null = %v, %v, want nil, nil", got, err)
	}
}

func TestJSONCmdSetValAfterExpanded(t *testing.T) {
	cmd := newJSONCmd(context.Background())
	for _, s := range []string{"first", "second"} {
		cmd.SetVal(`"` + s + `"`)
		if got, err := cmd.Expanded(); err != nil || got != s {
			t.Fatalf("Expanded() = %v, %v, want %q", got, err, s)
		}
	}
}

func TestJSONCmdReadReplyReplacesPreviousResult(t *testing.T) {
	cmd := newJSONCmd(context.Background())
	rd := proto.NewReader(strings.NewReader("$1\r\n1\r\n*1\r\n:2\r\n$1\r\n3\r\n$-1\r\n"))
	if err := cmd.readReply(rd); err != nil {
		t.Fatal(err)
	}
	if err := cmd.readReply(rd); err != nil {
		t.Fatal(err)
	}
	if got := cmd.Val(); got != "[2]" {
		t.Errorf("Val() after array reply = %q, want [2]", got)
	}
	if err := cmd.readReply(rd); err != nil {
		t.Fatal(err)
	}
	if got, err := cmd.Expanded(); err != nil || got != float64(3) {
		t.Errorf("Expanded() after bulk string = %v, %v, want 3", got, err)
	}
	if err := cmd.readReply(rd); err != Nil {
		t.Fatalf("readReply() = %v, want Nil", err)
	}
	if got := cmd.Val(); got != "" {
		t.Errorf("Val() after null reply = %q, want empty string", got)
	}
}
