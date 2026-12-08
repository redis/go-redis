package proto_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

type rawChunkReader struct {
	data  []byte
	chunk int
}

func (r *rawChunkReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.chunk, len(r.data))
	copy(p, r.data[:n])
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

type rawFailWriter struct {
	calls, failAt, shortBy int
	err                    error
}

func (w *rawFailWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == w.failAt {
		return len(p) - w.shortBy, w.err
	}
	return len(p), nil
}

func TestRawBulkWriterPreservesFrames(t *testing.T) {
	binary := string([]byte{'a', 0, '\r', '\n', 0xff, 'z'})
	bulk := func(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }
	frames := []string{bulk(""), bulk(binary), bulk(strings.Repeat("x", 32768)), bulk(strings.Repeat("y", (1<<20)+11)),
		"|1\r\n+meta\r\n" + bulk(binary) + "*3\r\n" + bulk(binary) + "_\r\n:9223372036854775807\r\n",
		"!6\r\nERR no\r\n", "=8\r\ntxt:abcd\r\n", "%2\r\n+k\r\n" + bulk(binary) + "+k\r\n" + bulk("again")}
	for i, frame := range frames {
		for _, chunk := range []int{7, 65536} {
			t.Run(fmt.Sprintf("frame=%d/chunk=%d", i, chunk), func(t *testing.T) {
				r := proto.NewReaderSize(&rawChunkReader{[]byte(frame + "+NEXT\r\n"), chunk}, 32<<10)
				var dst bytes.Buffer
				n, err := r.ReadRawReplyWriteTo(&dst)
				if err != nil || n != int64(len(frame)) || dst.String() != frame {
					t.Fatalf("n=%d want=%d error=%v", n, len(frame), err)
				}
				dst.Reset()
				n, err = r.ReadRawReplyWriteTo(&dst)
				if err != nil || n != 7 || dst.String() != "+NEXT\r\n" {
					t.Fatalf("next frame: n=%d data=%q err=%v", n, dst.String(), err)
				}
			})
		}
	}
}

func TestRawBulkWriterTruncationAndLargeAnnouncement(t *testing.T) {
	for _, frame := range []string{"$6\r\nab", "$6\r\nabcdef\r", "$2147483647\r\nx", "$9223372036854775807\r\nx"} {
		r := proto.NewReader(strings.NewReader(frame))
		var dst bytes.Buffer
		n, err := r.ReadRawReplyWriteTo(&dst)
		if err == nil || n != int64(dst.Len()) || dst.Len() > len(frame) {
			t.Fatalf("frame=%q n=%d len=%d err=%v", frame, n, dst.Len(), err)
		}
	}
}

func TestRawBulkWriterWriteErrors(t *testing.T) {
	sentinel := errors.New("destination failed")
	for _, tc := range []struct {
		name      string
		short     int
		err, want error
	}{{"short", 1, nil, io.ErrShortWrite}, {"error", 3, sentinel, sentinel}} {
		t.Run(tc.name, func(t *testing.T) {
			r := proto.NewReader(strings.NewReader("$6\r\nabcdef\r\n+NEXT\r\n"))
			w := &rawFailWriter{failAt: 3, shortBy: tc.short, err: tc.err}
			n, err := r.ReadRawReplyWriteTo(w)
			if !errors.Is(err, tc.want) || n != int64(4+8-tc.short) {
				t.Fatalf("n=%d err=%v", n, err)
			}
		})
	}
}

func BenchmarkRawBulkWriter(b *testing.B) {
	for _, width := range []int{3, 16} {
		var frame strings.Builder
		frame.WriteString("*" + strconv.Itoa(10000*width) + "\r\n")
		for range 10000 * width {
			frame.WriteString("$18\r\n123456789.01234567\r\n")
		}
		payload := frame.String()
		b.Run(fmt.Sprintf("columns=%d", width), func(b *testing.B) {
			r := proto.NewReader(strings.NewReader(payload))
			var dst bytes.Buffer
			dst.Grow(len(payload))
			source := strings.NewReader(payload)
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for b.Loop() {
				source.Reset(payload)
				r.Reset(source)
				dst.Reset()
				n, err := r.ReadRawReplyWriteTo(&dst)
				if err != nil || n != int64(len(payload)) {
					b.Fatal(n, err)
				}
			}
		})
	}
}

func TestRawBulkWriterDoesNotAllocatePerValue(t *testing.T) {
	payload := "*1000\r\n" + strings.Repeat("$3\r\nabc\r\n", 1000)
	source := strings.NewReader(payload)
	r := proto.NewReader(source)
	allocations := testing.AllocsPerRun(10, func() {
		source.Reset(payload)
		r.Reset(source)
		if _, err := r.ReadRawReplyWriteTo(io.Discard); err != nil {
			t.Fatal(err)
		}
	})
	if allocations > 1 {
		t.Fatalf("%.0f allocations for 1000 bulk values", allocations)
	}
}
