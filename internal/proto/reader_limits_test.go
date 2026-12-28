package proto_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// rejectedHeaders are reply headers whose length replyLen cannot decode: a
// negative bulk length below the nil marker, and length fields that overflow
// int so util.Atoi rejects them. readLine has already consumed the header when
// replyLen returns the error, so the rest of the frame cannot be located and
// must not be decoded as the next reply.
func rejectedHeaders() []struct{ name, header string } {
	return []struct{ name, header string }{
		{"negative bulk length", "$-2\r\n"},
		{"bulk length overflowing int", "$9223372036854775808\r\n"},
		{"push length overflowing int", ">9223372036854775808\r\n"},
		{"map length overflowing int", "%9223372036854775808\r\n"},
	}
}

// TestReader_RejectedLengthIsTerminalUntilReset covers the stream-integrity
// half of the guard: the rejected header has already been consumed, so the rest
// of the frame cannot be located. Any later read would decode the frame body as
// the next reply — which is how a pipelined/pending-push read could return a
// bogus success. The error therefore has to be fatal for the Reader, and only
// Reset may clear it.
func TestReader_RejectedLengthIsTerminalUntilReset(t *testing.T) {
	for _, tc := range rejectedHeaders() {
		t.Run(tc.name, func(t *testing.T) {
			// The bytes after the header stand for the unread part of the
			// rejected frame. They must never be parsed as the next reply.
			body := "+body\r\n"
			r := proto.NewReader(strings.NewReader(tc.header + body))
			fatalErr := func() error { _, err := r.ReadReply(); return err }()
			if fatalErr == nil {
				t.Fatalf("ReadReply on %q = nil error, want an error", tc.header)
			}
			if got, want := r.Buffered(), len(body); got != want {
				t.Fatalf("buffered after rejected header = %d, want %d (frame body consumed)", got, want)
			}

			for _, check := range []struct {
				name string
				read func() error
			}{
				{"ReadReply", func() error { _, err := r.ReadReply(); return err }},
				{"ReadString", func() error { _, err := r.ReadString(); return err }},
				{"ReadStringInto", func() error { _, err := r.ReadStringInto(make([]byte, 64)); return err }},
				{"ReadInt", func() error { _, err := r.ReadInt(); return err }},
				{"ReadArrayLen", func() error { _, err := r.ReadArrayLen(); return err }},
				{"ReadMapLen", func() error { _, err := r.ReadMapLen(); return err }},
				{"PeekReplyType", func() error { _, err := r.PeekReplyType(); return err }},
				{"Peek", func() error { _, err := r.Peek(1); return err }},
				{"PeekPushNotificationName", func() error { _, err := r.PeekPushNotificationName(); return err }},
				{"DiscardNext", r.DiscardNext},
				{"Discard", func() error { return r.Discard([]byte("+item")) }},
				{"ReadRawReply", func() error { _, err := r.ReadRawReply(); return err }},
				{"ReadRawReplyWriteTo", func() error { _, err := r.ReadRawReplyWriteTo(io.Discard); return err }},
			} {
				if err := check.read(); err != fatalErr {
					t.Errorf("%s after rejected header = %v; want the fatal error %v", check.name, err, fatalErr)
				}
			}
			if r.Buffered() != len(body) {
				t.Errorf("buffered after fatal reads = %d, want %d; a read consumed frame bytes", r.Buffered(), len(body))
			}
			if r.HasBufferedReply() {
				t.Error("HasBufferedReply after rejected header = true, want false")
			}

			r.Reset(strings.NewReader("+reset\r\n+next\r\n"))
			for _, want := range []string{"reset", "next"} {
				if got, err := r.ReadReply(); err != nil || got != want {
					t.Fatalf("ReadReply after Reset = %v, %v; want %q", got, err, want)
				}
			}
		})
	}
}

// TestReader_CommandReplyAfterFailedPushDrain mirrors what a client does when a
// pending RESP3 push notification cannot be drained: it reports the drain error
// and then reads the command reply on the same Reader. The rejected header makes
// the drain fail mid-frame, so the command reply read must return that same
// error instead of treating the push's remaining bytes as the reply.
func TestReader_CommandReplyAfterFailedPushDrain(t *testing.T) {
	push := ">2\r\n+message\r\n$-2\r\n"
	r := proto.NewReader(strings.NewReader(push + "+PONG\r\n"))
	_, drainErr := r.ReadReply()
	if drainErr == nil {
		t.Fatal("push drain: ReadReply = nil error, want the rejected length error")
	}
	reply, err := r.ReadString()
	if err != drainErr {
		t.Fatalf("command reply read = %q, %v; want the drain error %v (frame body decoded as a reply)", reply, err, drainErr)
	}
}

func assertFatalUntilReset(t *testing.T, r *proto.Reader, fatalErr error, wantBuffered int) {
	t.Helper()

	for _, check := range []struct {
		name string
		read func() error
	}{
		{"ReadReply", func() error { _, err := r.ReadReply(); return err }},
		{"ReadString", func() error { _, err := r.ReadString(); return err }},
		{"ReadStringInto", func() error { _, err := r.ReadStringInto(make([]byte, 64)); return err }},
		{"ReadInt", func() error { _, err := r.ReadInt(); return err }},
		{"ReadArrayLen", func() error { _, err := r.ReadArrayLen(); return err }},
		{"ReadMapLen", func() error { _, err := r.ReadMapLen(); return err }},
		{"PeekReplyType", func() error { _, err := r.PeekReplyType(); return err }},
		{"Peek", func() error { _, err := r.Peek(1); return err }},
		{"PeekPushNotificationName", func() error { _, err := r.PeekPushNotificationName(); return err }},
		{"DiscardNext", r.DiscardNext},
		{"Discard", func() error { return r.Discard([]byte("+item")) }},
		{"ReadRawReply", func() error { _, err := r.ReadRawReply(); return err }},
		{"ReadRawReplyWriteTo", func() error {
			n, err := r.ReadRawReplyWriteTo(io.Discard)
			if n != 0 {
				t.Errorf("ReadRawReplyWriteTo after fatal error wrote %d bytes, want 0", n)
			}
			return err
		}},
	} {
		if err := check.read(); err != fatalErr {
			t.Errorf("%s after fatal error = %v; want %v", check.name, err, fatalErr)
		}
	}
	if r.Buffered() != wantBuffered {
		t.Errorf("buffered after fatal reads = %d, want %d; a read consumed frame bytes", r.Buffered(), wantBuffered)
	}
	if r.HasBufferedReply() {
		t.Error("HasBufferedReply after fatal error = true, want false")
	}

	r.Reset(strings.NewReader("+reset\r\n+next\r\n"))
	for _, want := range []string{"reset", "next"} {
		if got, err := r.ReadReply(); err != nil || got != want {
			t.Fatalf("ReadReply after Reset = %v, %v; want %q", got, err, want)
		}
	}
}

// TestReader_OverflowingBulkLengthIsTerminalUntilReset verifies that bulk
// lengths whose +2 CRLF addition would overflow int (math.MaxInt and
// math.MaxInt-1) are rejected cleanly across all bulk-reading paths instead of
// wrapping to negative counts (bufio.ErrNegativeCount or false io.EOF), and
// that the error poisons the Reader until Reset.
func TestReader_OverflowingBulkLengthIsTerminalUntilReset(t *testing.T) {
	lengths := []struct {
		name string
		n    int
	}{
		{"MaxInt", math.MaxInt},
		{"MaxInt-1", math.MaxInt - 1},
	}

	readers := []struct {
		name       string
		prefixes   []byte
		directLine bool
		read       func(t *testing.T, r *proto.Reader, line []byte, headerLen int) error
	}{
		{
			name:     "ReadReply",
			prefixes: []byte{proto.RespString, proto.RespVerbatim, proto.RespBlobError},
			read: func(_ *testing.T, r *proto.Reader, _ []byte, _ int) error {
				_, err := r.ReadReply()
				return err
			},
		},
		{
			name:     "ReadString",
			prefixes: []byte{proto.RespString},
			read: func(_ *testing.T, r *proto.Reader, _ []byte, _ int) error {
				_, err := r.ReadString()
				return err
			},
		},
		{
			name:     "ReadStringInto",
			prefixes: []byte{proto.RespString},
			read: func(_ *testing.T, r *proto.Reader, _ []byte, _ int) error {
				_, err := r.ReadStringInto(make([]byte, 64))
				return err
			},
		},
		{
			name:     "DiscardNext",
			prefixes: []byte{proto.RespString, proto.RespVerbatim, proto.RespBlobError},
			read: func(_ *testing.T, r *proto.Reader, _ []byte, _ int) error {
				return r.DiscardNext()
			},
		},
		{
			name:       "Discard",
			prefixes:   []byte{proto.RespString, proto.RespVerbatim, proto.RespBlobError},
			directLine: true,
			read: func(_ *testing.T, r *proto.Reader, line []byte, _ int) error {
				return r.Discard(line)
			},
		},
		{
			name:     "ReadRawReply",
			prefixes: []byte{proto.RespString, proto.RespVerbatim, proto.RespBlobError},
			read: func(_ *testing.T, r *proto.Reader, _ []byte, _ int) error {
				_, err := r.ReadRawReply()
				return err
			},
		},
		{
			name:     "ReadRawReplyWriteTo",
			prefixes: []byte{proto.RespString, proto.RespVerbatim, proto.RespBlobError},
			read: func(t *testing.T, r *proto.Reader, _ []byte, headerLen int) error {
				written, err := r.ReadRawReplyWriteTo(io.Discard)
				if written != int64(headerLen) {
					t.Errorf("ReadRawReplyWriteTo wrote %d bytes, want %d", written, headerLen)
				}
				return err
			},
		},
	}

	body := "+body\r\n"
	for _, rd := range readers {
		for _, prefix := range rd.prefixes {
			for _, tc := range lengths {
				name := fmt.Sprintf("%s/%c/%s", rd.name, prefix, tc.name)
				t.Run(name, func(t *testing.T) {
					line := fmt.Sprintf("%c%d", prefix, tc.n)
					header := line + "\r\n"
					src := header + body
					if rd.directLine {
						src = body
					}
					r := proto.NewReader(strings.NewReader(src))
					if rd.directLine {
						// Populate bufio.Reader so r.Buffered() reflects the unread frame body.
						if _, err := r.Peek(len(body)); err != nil {
							t.Fatalf("Peek = %v, want nil", err)
						}
					}

					fatalErr := rd.read(t, r, []byte(line), len(header))
					if fatalErr == nil {
						t.Fatalf("%s on %q = nil, want invalid bulk length error", rd.name, header)
					}
					if errors.Is(fatalErr, bufio.ErrNegativeCount) || errors.Is(fatalErr, io.EOF) {
						t.Fatalf("%s on %q returned %v; want invalid bulk length error", rd.name, header, fatalErr)
					}
					if !strings.Contains(fatalErr.Error(), "invalid bulk length") {
						t.Fatalf("%s on %q returned %v; want error containing %q", rd.name, header, fatalErr, "invalid bulk length")
					}
					if got, want := r.Buffered(), len(body); got != want {
						t.Fatalf("buffered after rejected header = %d, want %d", got, want)
					}

					assertFatalUntilReset(t, r, fatalErr, len(body))
				})
			}
		}
	}
}

// TestReader_CommandReplyAfterFailedPushDrainOverflow verifies that a RESP3
// push notification containing an overflowing bulk length poisons the Reader so
// the following command reply read returns the drain error instead of decoding
// unread push bytes.
func TestReader_CommandReplyAfterFailedPushDrainOverflow(t *testing.T) {
	push := fmt.Sprintf(">2\r\n+message\r\n$%d\r\n", math.MaxInt)
	r := proto.NewReader(strings.NewReader(push + "+PONG\r\n"))
	_, drainErr := r.ReadReply()
	if drainErr == nil {
		t.Fatal("push drain: ReadReply = nil error, want invalid bulk length error")
	}
	if !strings.Contains(drainErr.Error(), "invalid bulk length") {
		t.Fatalf("push drain: ReadReply = %v; want error containing %q", drainErr, "invalid bulk length")
	}
	reply, err := r.ReadString()
	if err != drainErr {
		t.Fatalf("command reply read = %q, %v; want the drain error %v", reply, err, drainErr)
	}
}

// TestReader_RawReplyBufferOverflowIsTerminalUntilReset verifies that when a
// bulk length is individually representable (math.MaxInt-2) but adding it to
// the already-accumulated raw reply header overflows int, ReadRawReply poisons
// the Reader so subsequent reads cannot decode the unread frame body.
func TestReader_RawReplyBufferOverflowIsTerminalUntilReset(t *testing.T) {
	body := "+body\r\n"
	header := fmt.Sprintf("$%d\r\n", math.MaxInt-2)
	r := proto.NewReader(strings.NewReader(header + body))

	_, fatalErr := r.ReadRawReply()
	if fatalErr == nil {
		t.Fatalf("ReadRawReply on %q = nil, want overflow error", header)
	}
	if !strings.Contains(fatalErr.Error(), "overflows the reply buffer") {
		t.Fatalf("ReadRawReply on %q returned %v; want error containing %q", header, fatalErr, "overflows the reply buffer")
	}
	if got, want := r.Buffered(), len(body); got != want {
		t.Fatalf("buffered after rejected header = %d, want %d", got, want)
	}

	assertFatalUntilReset(t, r, fatalErr, len(body))
}
