package proto_test

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func BenchmarkReader_ParseReply_Status(b *testing.B) {
	benchmarkParseReply(b, "+OK\r\n", false)
}

func BenchmarkReader_ParseReply_Int(b *testing.B) {
	benchmarkParseReply(b, ":1\r\n", false)
}

func BenchmarkReader_ParseReply_Float(b *testing.B) {
	benchmarkParseReply(b, ",123.456\r\n", false)
}

func BenchmarkReader_ParseReply_Bool(b *testing.B) {
	benchmarkParseReply(b, "#t\r\n", false)
}

func BenchmarkReader_ParseReply_BigInt(b *testing.B) {
	benchmarkParseReply(b, "(3492890328409238509324850943850943825024385\r\n", false)
}

func BenchmarkReader_ParseReply_Error(b *testing.B) {
	benchmarkParseReply(b, "-Error message\r\n", true)
}

func BenchmarkReader_ParseReply_Nil(b *testing.B) {
	benchmarkParseReply(b, "_\r\n", true)
}

func BenchmarkReader_ParseReply_BlobError(b *testing.B) {
	benchmarkParseReply(b, "!21\r\nSYNTAX invalid syntax", true)
}

func BenchmarkReader_ParseReply_String(b *testing.B) {
	benchmarkParseReply(b, "$5\r\nhello\r\n", false)
}

func BenchmarkReader_ParseReply_Verb(b *testing.B) {
	benchmarkParseReply(b, "$9\r\ntxt:hello\r\n", false)
}

func BenchmarkReader_ParseReply_Slice(b *testing.B) {
	benchmarkParseReply(b, "*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n", false)
}

func BenchmarkReader_ParseReply_Set(b *testing.B) {
	benchmarkParseReply(b, "~2\r\n$5\r\nhello\r\n$5\r\nworld\r\n", false)
}

func BenchmarkReader_ParseReply_Push(b *testing.B) {
	benchmarkParseReply(b, ">2\r\n$5\r\nhello\r\n$5\r\nworld\r\n", false)
}

func BenchmarkReader_ParseReply_Map(b *testing.B) {
	benchmarkParseReply(b, "%2\r\n$5\r\nhello\r\n$5\r\nworld\r\n+key\r\n+value\r\n", false)
}

func BenchmarkReader_ParseReply_Attr(b *testing.B) {
	benchmarkParseReply(b, "%1\r\n+key\r\n+value\r\n+hello\r\n", false)
}

func TestReader_ReadLine(t *testing.T) {
	original := bytes.Repeat([]byte("a"), 8192)
	original[len(original)-2] = '\r'
	original[len(original)-1] = '\n'
	r := proto.NewReader(bytes.NewReader(original))
	read, err := r.ReadLine()
	if err != nil && err != io.EOF {
		t.Errorf("Should be able to read the full buffer: %v", err)
	}

	if !bytes.Equal(read, original[:len(original)-2]) {
		t.Errorf("Values must be equal: %d expected %d", len(read), len(original[:len(original)-2]))
	}
}

func BenchmarkReader_ReadFloat(b *testing.B) {
	buf := new(bytes.Buffer)
	for i := 0; i < b.N; i++ {
		fmt.Fprint(buf, ",123.456\r\n")
	}
	p := proto.NewReader(buf)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := p.ReadFloat()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// loopFrameReader is an io.Reader that returns the same RESP frame over and
// over without ever returning io.EOF. It lets the benchmark helpers below
// run for any b.N with O(1) memory — earlier versions materialised
// bytes.Repeat(frame, b.N) up front and OOM'd on CI when the test framework
// escalated b.N to the tens of thousands at 1 MiB payloads.
type loopFrameReader struct {
	frame []byte
	pos   int
}

func (r *loopFrameReader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if r.pos == len(r.frame) {
			r.pos = 0
		}
		c := copy(p[n:], r.frame[r.pos:])
		r.pos += c
		n += c
	}
	return n, nil
}

func makeBulkStringFrame(payloadSize int) []byte {
	payload := bytes.Repeat([]byte{'a'}, payloadSize)
	header := fmt.Appendf(nil, "$%d\r\n", payloadSize)
	frame := make([]byte, 0, len(header)+payloadSize+2)
	frame = append(frame, header...)
	frame = append(frame, payload...)
	frame = append(frame, '\r', '\n')
	return frame
}

// benchmarkReadStringInto and benchmarkReadString compare the allocation
// behaviour of reading a bulk string into a pre-allocated buffer versus the
// standard ReadString call that returns a fresh string each time.
func benchmarkReadStringInto(b *testing.B, payloadSize int) {
	frame := makeBulkStringFrame(payloadSize)
	p := proto.NewReader(&loopFrameReader{frame: frame})
	buf := make([]byte, payloadSize)

	b.SetBytes(int64(payloadSize))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err := p.ReadStringInto(buf); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkReadString(b *testing.B, payloadSize int) {
	frame := makeBulkStringFrame(payloadSize)
	p := proto.NewReader(&loopFrameReader{frame: frame})

	b.SetBytes(int64(payloadSize))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err := p.ReadString(); err != nil {
			b.Fatal(err)
		}
	}
}

// CI-friendly wrappers. Sizes capped at 64 KiB to keep peak memory under
// the GitHub Actions ubuntu-latest budget. The benchmark* helpers above
// can be invoked directly with larger sizes for off-CI analysis.
func BenchmarkReader_ReadStringInto_64B(b *testing.B)   { benchmarkReadStringInto(b, 64) }
func BenchmarkReader_ReadStringInto_4KiB(b *testing.B)  { benchmarkReadStringInto(b, 4*1024) }
func BenchmarkReader_ReadStringInto_64KiB(b *testing.B) { benchmarkReadStringInto(b, 64*1024) }

func BenchmarkReader_ReadString_64B(b *testing.B)   { benchmarkReadString(b, 64) }
func BenchmarkReader_ReadString_4KiB(b *testing.B)  { benchmarkReadString(b, 4*1024) }
func BenchmarkReader_ReadString_64KiB(b *testing.B) { benchmarkReadString(b, 64*1024) }

func benchmarkParseReply(b *testing.B, reply string, wanterr bool) {
	buf := new(bytes.Buffer)
	for i := 0; i < b.N; i++ {
		fmt.Fprint(buf, reply)
	}
	p := proto.NewReader(buf)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := p.ReadReply()
		if !wanterr && err != nil {
			b.Fatal(err)
		}
	}
}

func TestReader_ReadStringInto_BulkString(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte("$5\r\nhello\r\n")))
	buf := make([]byte, 16)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if n != 5 {
		t.Fatalf("n = %d, want 5", n)
	}
	if string(buf[:n]) != "hello" {
		t.Fatalf("got %q, want %q", buf[:n], "hello")
	}
}

func TestReader_ReadStringInto_Status(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte("+OK\r\n")))
	buf := make([]byte, 16)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if string(buf[:n]) != "OK" {
		t.Fatalf("got %q, want %q", buf[:n], "OK")
	}
}

func TestReader_ReadStringInto_Int(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte(":42\r\n")))
	buf := make([]byte, 16)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if string(buf[:n]) != "42" {
		t.Fatalf("got %q, want %q", buf[:n], "42")
	}
}

// When the destination buffer VISIBLY has room for the trailing CRLF
// (len(buf) >= n+2), ReadStringInto takes the fast path that reads
// payload+CRLF in a single io.ReadFull. Verify it returns the right payload
// AND leaves the stream aligned so the following reply parses correctly.
func TestReader_ReadStringInto_FastPathStreamAligned(t *testing.T) {
	// Two bulk strings back to back.
	r := proto.NewReader(bytes.NewReader([]byte("$5\r\nhello\r\n$5\r\nworld\r\n")))

	buf := make([]byte, 7) // len 7 >= 5+2 -> fast path
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto #1: %v", err)
	}
	if n != 5 || string(buf[:n]) != "hello" {
		t.Fatalf("#1 got %q (n=%d), want hello", buf[:n], n)
	}
	// Second reply must be intact (stream not corrupted by the CRLF handling).
	s, err := r.ReadString()
	if err != nil {
		t.Fatalf("ReadString #2: %v", err)
	}
	if s != "world" {
		t.Fatalf("#2 got %q, want world", s)
	}
}

// Regression: a sub-slice of a larger buffer exposes trailing CAPACITY that
// belongs to the caller's next packed segment. The fast path must gate on
// len, not cap — the old cap gate wrote the trailing CRLF past len(buf) into
// the neighboring segment, silently corrupting caller-owned memory.
func TestReader_ReadStringInto_NeverWritesPastLen(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte("$5\r\nhello\r\n")))

	big := make([]byte, 10)
	for i := range big {
		big[i] = 'Z'
	}
	segment := big[:5] // len 5, cap 10: spare capacity belongs to big[5:]
	n, err := r.ReadStringInto(segment)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if string(segment[:n]) != "hello" {
		t.Fatalf("got %q, want hello", segment[:n])
	}
	if string(big[5:]) != "ZZZZZ" {
		t.Fatalf("bytes past len(buf) were modified: big[5:] = %q, want ZZZZZ", big[5:])
	}
}

// When the buffer is exactly the payload size (cap == n), ReadStringInto uses
// the slow path (read payload, discard CRLF). It must still align the stream.
func TestReader_ReadStringInto_ExactBufStreamAligned(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte("$5\r\nhello\r\n$5\r\nworld\r\n")))

	buf := make([]byte, 5) // cap == len == 5 -> slow path
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto #1: %v", err)
	}
	if string(buf[:n]) != "hello" {
		t.Fatalf("#1 got %q, want hello", buf[:n])
	}
	s, err := r.ReadString()
	if err != nil {
		t.Fatalf("ReadString #2: %v", err)
	}
	if s != "world" {
		t.Fatalf("#2 got %q, want world", s)
	}
}

func TestReader_ReadStringInto_Float(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte(",3.14\r\n")))
	buf := make([]byte, 16)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if string(buf[:n]) != "3.14" {
		t.Fatalf("got %q, want %q", buf[:n], "3.14")
	}
}

func TestReader_ReadStringInto_VerbatimNotSupported(t *testing.T) {
	// Verbatim strings are not handled by ReadStringInto — see the godoc
	// on ReadStringInto for the rationale (avoiding a stale-line[0] hazard
	// after bufio refill). A verbatim reply must surface as an error rather
	// than being silently parsed.
	r := proto.NewReader(bytes.NewReader([]byte("=9\r\ntxt:hello\r\n")))
	buf := make([]byte, 16)
	if _, err := r.ReadStringInto(buf); err == nil {
		t.Fatal("expected error for verbatim reply, got nil")
	}
}

// TestReader_ReadStringInto_BulkStringStartingWithEqRefill exercises a
// large bulk-string payload of '=' bytes sized to exactly bufio's internal
// buffer, which forces bufio.fill() to run during the final io.ReadFull
// step and place '=' bytes at position 0 of bufio.buf — the same slot
// that line[0] points at.
//
// Historically a `if line[0] == RespVerbatim` check ran AFTER the refill,
// causing the regular bulk string to be misclassified as verbatim and
// 4 bytes silently stripped from the caller's payload. The hazard class
// has since been removed structurally — ReadStringInto no longer handles
// RespVerbatim at all — so this test now also acts as a guard against
// re-introducing verbatim support without re-introducing the bug.
func TestReader_ReadStringInto_BulkStringStartingWithEqRefill(t *testing.T) {
	const size = proto.DefaultBufferSize // exactly bufio buffer size
	payload := bytes.Repeat([]byte{'='}, size)
	src := make([]byte, 0, size+16)
	src = append(src, fmt.Appendf(nil, "$%d\r\n", size)...)
	src = append(src, payload...)
	src = append(src, '\r', '\n')

	r := proto.NewReader(bytes.NewReader(src))
	buf := make([]byte, size)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if n != size {
		t.Fatalf("n = %d, want %d (4 bytes would be stripped on regression)", n, size)
	}
	if !bytes.Equal(buf[:n], payload) {
		t.Fatal("payload mismatch — possible verbatim-misdetection regression")
	}
}

func TestReader_ReadStringInto_Nil(t *testing.T) {
	// RESP3 nil
	r := proto.NewReader(bytes.NewReader([]byte("_\r\n")))
	buf := make([]byte, 16)
	if _, err := r.ReadStringInto(buf); err != proto.Nil {
		t.Fatalf("got err=%v, want proto.Nil", err)
	}
	// RESP2 nil bulk
	r = proto.NewReader(bytes.NewReader([]byte("$-1\r\n")))
	if _, err := r.ReadStringInto(buf); err != proto.Nil {
		t.Fatalf("got err=%v, want proto.Nil for $-1", err)
	}
}

func TestReader_ReadStringInto_Error(t *testing.T) {
	r := proto.NewReader(bytes.NewReader([]byte("-ERR something bad\r\n")))
	buf := make([]byte, 16)
	_, err := r.ReadStringInto(buf)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err == proto.Nil {
		t.Fatalf("got proto.Nil, want ERR")
	}
}

func TestReader_ReadStringInto_BufferTooSmall(t *testing.T) {
	// Feed two consecutive bulk-string replies. The first read uses a
	// too-small buf and must error; the second must succeed cleanly. This
	// guards the drain-on-error behaviour — without it, the unread payload
	// of the first reply would leak into the stream and the second read
	// would parse garbage.
	src := []byte("$5\r\nhello\r\n$5\r\nworld\r\n")
	r := proto.NewReader(bytes.NewReader(src))

	smallBuf := make([]byte, 3)
	n, err := r.ReadStringInto(smallBuf)
	if err == nil {
		t.Fatal("expected buffer-too-small error, got nil")
	}
	if n != 0 {
		t.Fatalf("got n=%d on error, want 0", n)
	}

	// After the drain, the reader is aligned at the start of the second
	// reply. A normal read must parse it as "world".
	bigBuf := make([]byte, 16)
	n, err = r.ReadStringInto(bigBuf)
	if err != nil {
		t.Fatalf("follow-up ReadStringInto: %v (connection left misaligned by the buffer-too-small drain)", err)
	}
	if n != 5 || string(bigBuf[:n]) != "world" {
		t.Fatalf("follow-up: got n=%d %q, want 5 \"world\"", n, bigBuf[:n])
	}
}

func TestReader_Discard_NilReplies(t *testing.T) {
	// Discard must consume only the header line of a nil reply, leaving the
	// following reply byte-aligned. A nil bulk string ($-1), verbatim (=-1)
	// and blob error (!-1) each have no payload; discarding an extra 2 bytes
	// (the phantom payload CRLF) eats into the next reply and desyncs a
	// pooled connection so one command's data bleeds into another's.
	nilHeaders := []string{"$-1", "=-1", "!-1", "*-1", "%-1"}
	for _, h := range nilHeaders {
		src := h + "\r\n$5\r\nhello\r\n"
		r := proto.NewReader(bytes.NewReader([]byte(src)))
		if err := r.DiscardNext(); err != nil {
			t.Fatalf("%s: DiscardNext: %v", h, err)
		}
		s, err := r.ReadString()
		if err != nil {
			t.Fatalf("%s: follow-up ReadString: %v (stream left misaligned by Discard)", h, err)
		}
		if s != "hello" {
			t.Fatalf("%s: follow-up got %q, want \"hello\"", h, s)
		}
	}
}

func TestReader_Discard_AttributeWithNilValue(t *testing.T) {
	// A RESP3 attribute carrying a nil bulk value is skipped via Discard on
	// the read path (ReadLine -> RespAttr -> Discard). The real reply that
	// follows the attribute must parse unchanged.
	src := "|1\r\n$3\r\nttl\r\n$-1\r\n$6\r\nsecond\r\n"
	r := proto.NewReader(bytes.NewReader([]byte(src)))
	s, err := r.ReadString()
	if err != nil {
		t.Fatalf("ReadString after nil-valued attribute: %v", err)
	}
	if s != "second" {
		t.Fatalf("got %q, want \"second\"", s)
	}
}

func TestReader_Discard_MapCountOverflow(t *testing.T) {
	// A valid map is discarded pair-by-pair and leaves the next reply aligned.
	src := "%2\r\n+a\r\n+1\r\n+b\r\n+2\r\n$5\r\nhello\r\n"
	r := proto.NewReader(bytes.NewReader([]byte(src)))
	if err := r.DiscardNext(); err != nil {
		t.Fatalf("DiscardNext on valid map: %v", err)
	}
	if s, err := r.ReadString(); err != nil || s != "hello" {
		t.Fatalf("follow-up ReadString = %q, %v; want \"hello\", nil", s, err)
	}

	// A map (and an attribute) advertising a count above MaxInt/2 used to make
	// the n*2 element loop overflow int to a negative bound, skip the body and
	// return nil, leaving the map bytes to be read as the next reply. Iterating
	// over pairs instead means the oversized frame is rejected with an error
	// rather than silently desyncing a pooled connection.
	for _, h := range []string{"%4611686018427387904", "|4611686018427387904"} {
		src := h + "\r\n+k\r\n+v\r\n:42\r\n"
		r := proto.NewReader(bytes.NewReader([]byte(src)))
		if err := r.DiscardNext(); err == nil {
			t.Fatalf("%s: DiscardNext returned nil; oversized count was silently skipped", h)
		}
	}
}

func TestReader_Discard_AggregateWithAttributedElements(t *testing.T) {
	// Inside an aggregate an attribute decorates the element after it and is
	// not an element of its own, as ReadReply and ReadRawReply already treat
	// it. Discarding the aggregate must consume the attribute together with
	// that element and leave the next reply aligned.
	attr := "|1\r\n+key-popularity\r\n,0.19\r\n"
	frames := []string{
		"*2\r\n" + attr + ":1\r\n:2\r\n",
		"~2\r\n:1\r\n" + attr + attr + ":2\r\n",
		">2\r\n+message\r\n" + attr + "$2\r\nhi\r\n",
		"%1\r\n" + attr + "+field\r\n" + attr + "*1\r\n" + attr + ":3\r\n",
		"*1\r\n|1\r\n" + attr + "+k\r\n*1\r\n" + attr + "+v\r\n:4\r\n",
		// A long attribute value makes the reader refill its buffer while
		// the attribute is being discarded.
		"*1\r\n|1\r\n+k\r\n$40\r\n" + string(bytes.Repeat([]byte("x"), 40)) + "\r\n:5\r\n",
	}
	for _, frame := range frames {
		for _, size := range []int{16, 4096} {
			r := proto.NewReaderSize(bytes.NewReader([]byte(frame+"$5\r\nhello\r\n")), size)
			if err := r.DiscardNext(); err != nil {
				t.Fatalf("%q (buffer %d): DiscardNext: %v", frame, size, err)
			}
			if s, err := r.ReadString(); err != nil || s != "hello" {
				t.Fatalf("%q (buffer %d): follow-up ReadString = %q, %v; want \"hello\", nil (stream left misaligned by Discard)", frame, size, s, err)
			}
		}
	}
}

func TestReader_ReadStringInto_Large(t *testing.T) {
	// Payload deliberately larger than the default bufio buffer (32 KiB)
	// so we exercise the path where bufio.Reader drains its internal
	// buffer first and then reads remaining bytes directly into buf.
	const size = proto.DefaultBufferSize * 4
	payload := bytes.Repeat([]byte{'a'}, size)
	src := make([]byte, 0, size+32)
	src = append(src, fmt.Appendf(nil, "$%d\r\n", size)...)
	src = append(src, payload...)
	src = append(src, '\r', '\n')

	r := proto.NewReader(bytes.NewReader(src))
	buf := make([]byte, size)
	n, err := r.ReadStringInto(buf)
	if err != nil {
		t.Fatalf("ReadStringInto: %v", err)
	}
	if n != size {
		t.Fatalf("n = %d, want %d", n, size)
	}
	if !bytes.Equal(buf[:n], payload) {
		t.Fatal("payload mismatch")
	}
}

func TestReader_ReadSlice_RejectsNonArrayHeader(t *testing.T) {
	// ReadSlice used to size the slice from any header line. A map header
	// read only half its frames, an integer was taken as an element count and
	// read the next reply into the slice, and :-1 panicked in make.
	for _, src := range []string{
		"%1\r\n+k\r\n+v\r\n",
		":1\r\n+next\r\n",
		":-1\r\n",
		"$1\r\nx\r\n",
	} {
		r := proto.NewReader(bytes.NewReader([]byte(src)))
		if v, err := r.ReadSlice(); err == nil {
			t.Fatalf("%q: ReadSlice = %v, nil; want an error", src, v)
		}
	}

	for _, src := range []string{"*2\r\n+a\r\n:1\r\n", "~2\r\n+a\r\n:1\r\n", ">2\r\n+a\r\n:1\r\n"} {
		r := proto.NewReader(bytes.NewReader([]byte(src)))
		v, err := r.ReadSlice()
		if err != nil || len(v) != 2 {
			t.Fatalf("%q: ReadSlice = %v, %v; want 2 elements", src, v, err)
		}
	}
}

func TestReadStringDoesNotPreallocateAnAnnouncedLength(t *testing.T) {
	const declared = 1 << 30 // 1 GiB: a header the server never backs with bytes

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	rd := proto.NewReader(bytes.NewReader([]byte("$" + strconv.Itoa(declared) + "\r\n")))
	if _, err := rd.ReadString(); err == nil {
		t.Fatal("ReadString succeeded without a body")
	}

	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
		t.Fatalf("ReadString allocated %d bytes for an announced %d-byte bulk", allocated, declared)
	}
}

func TestReadRawReplyDoesNotPreallocateAnAnnouncedLength(t *testing.T) {
	const declared = 1 << 30

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	rd := proto.NewReader(bytes.NewReader([]byte("$" + strconv.Itoa(declared) + "\r\n")))
	if _, err := rd.ReadRawReply(); err == nil {
		t.Fatal("ReadRawReply succeeded without a body")
	}

	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
		t.Fatalf("ReadRawReply allocated %d bytes for an announced %d-byte bulk", allocated, declared)
	}
}

func TestReadStringRejectsAnUnrepresentableBulkLength(t *testing.T) {
	rd := proto.NewReader(bytes.NewReader([]byte("$9223372036854775807\r\n")))
	if _, err := rd.ReadString(); err == nil {
		t.Fatal("ReadString accepted a bulk length that cannot be represented")
	}
}

func TestReadStringStillReadsABulkBody(t *testing.T) {
	rd := proto.NewReader(bytes.NewReader([]byte("$5\r\nhello\r\n")))
	got, err := rd.ReadString()
	if err != nil {
		t.Fatalf("ReadString: %v", err)
	}
	if got != "hello" {
		t.Fatalf("ReadString = %q, want %q", got, "hello")
	}
}

// bulkPrealloc is the boundary above which readBulkBody grows instead of
// allocating the announced length in one span. Keep in sync with
// proto.maxBulkPrealloc.
const bulkPrealloc = 32 << 20

func TestReadStringReadsBulkBodiesAcrossTheGrowthBoundary(t *testing.T) {
	sizes := []int{
		1<<20 - 1,
		1 << 20,
		1<<20 + 1,
		3 << 20,
		bulkPrealloc - 1,
		bulkPrealloc,
		bulkPrealloc + 1,
	}
	for _, size := range sizes {
		payload := bytes.Repeat([]byte{'x'}, size)
		frame := append([]byte("$"+strconv.Itoa(size)+"\r\n"), payload...)
		frame = append(frame, "\r\n+OK\r\n"...)

		rd := proto.NewReader(bytes.NewReader(frame))
		got, err := rd.ReadString()
		if err != nil {
			t.Fatalf("size %d: ReadString: %v", size, err)
		}
		if len(got) != size || !bytes.Equal([]byte(got), payload) {
			t.Fatalf("size %d: ReadString returned %d bytes", size, len(got))
		}
		next, err := rd.ReadString()
		if err != nil {
			t.Fatalf("size %d: next ReadString: %v", size, err)
		}
		if next != "OK" {
			t.Fatalf("size %d: next ReadString = %q, want %q", size, next, "OK")
		}
	}
}

// eofWithFinalBytesReader returns its last bytes together with io.EOF, the
// shape io.ReadFull accepts because the body is complete.
type eofWithFinalBytesReader struct{ data []byte }

func (r *eofWithFinalBytesReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestReadStringAcceptsTheFinalReadWithError(t *testing.T) {
	size := bulkPrealloc + 1024
	payload := bytes.Repeat([]byte{'y'}, size)
	frame := append([]byte("$"+strconv.Itoa(size)+"\r\n"), payload...)
	frame = append(frame, "\r\n"...)

	rd := proto.NewReader(&eofWithFinalBytesReader{data: frame})
	got, err := rd.ReadString()
	if err != nil {
		t.Fatalf("ReadString: %v", err)
	}
	if len(got) != size || !bytes.Equal([]byte(got), payload) {
		t.Fatalf("ReadString returned %d bytes, want %d", len(got), size)
	}
}

// The raw path adds the bulk length to the length of the accumulated reply. A
// length that is representable on its own overflows that sum, and a peer that
// keeps sending must get an error instead of a panic.
func TestReadRawReplyRejectsAnOverflowingBulkLength(t *testing.T) {
	declared := math.MaxInt - 10
	frame := []byte("$" + strconv.Itoa(declared) + "\r\n")
	frame = append(frame, bytes.Repeat([]byte{'x'}, bulkPrealloc)...)

	rd := proto.NewReader(bytes.NewReader(frame))
	if _, err := rd.ReadRawReply(); err == nil {
		t.Fatal("ReadRawReply accepted a bulk length that overflows the reply buffer")
	}
}

// A raw reply accumulates several large bulks in one buffer: the spare
// capacity the buffer already has must be filled before it is reallocated, and
// the exact reply bytes must come back.
func TestReadRawReplyReadsAnArrayOfLargeBulks(t *testing.T) {
	size := bulkPrealloc + 1
	payload := bytes.Repeat([]byte{'x'}, size)
	frame := []byte("*2\r\n")
	for i := 0; i < 2; i++ {
		frame = append(frame, '$')
		frame = strconv.AppendInt(frame, int64(size), 10)
		frame = append(frame, "\r\n"...)
		frame = append(frame, payload...)
		frame = append(frame, "\r\n"...)
	}
	frame = append(frame, "+OK\r\n"...)

	rd := proto.NewReader(bytes.NewReader(frame))
	raw, err := rd.ReadRawReply()
	if err != nil {
		t.Fatalf("ReadRawReply: %v", err)
	}
	if !bytes.Equal(raw, frame[:len(frame)-5]) {
		t.Fatalf("ReadRawReply returned %d bytes that do not match the frame", len(raw))
	}
	next, err := rd.ReadString()
	if err != nil {
		t.Fatalf("ReadString after the raw reply: %v", err)
	}
	if next != "OK" {
		t.Fatalf("ReadString after the raw reply = %q, want %q", next, "OK")
	}
}

func TestReader_ReadReply_AnnouncedAggregateCountIsNotPreallocated(t *testing.T) {
	// A header that announces a huge aggregate and sends no elements must
	// fail with the read error, without allocating in proportion to the
	// announced count: 20M elements would be 320 MB of slice slots (and
	// over 1 GB of map buckets) if the count were trusted.
	for _, data := range []string{"*20000000\r\n", "%20000000\r\n", "~20000000\r\n"} {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		r := proto.NewReader(bytes.NewReader([]byte(data)))
		if _, err := r.ReadReply(); err == nil {
			t.Fatalf("%q: expected an error for a header with no elements", data)
		}
		runtime.ReadMemStats(&after)
		if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 64<<20 {
			t.Fatalf("%q: allocated %d bytes from the announced count alone", data, alloc)
		}
	}
}

func TestReader_ReadReply_AggregateStillGrowsPastPreallocCap(t *testing.T) {
	// Aggregates larger than the preallocation cap must still be read in
	// full, growing as elements arrive.
	var sb strings.Builder
	n := (1 << 16) + 100 // just past the reader's aggregate preallocation cap
	fmt.Fprintf(&sb, "*%d\r\n", n)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, ":%d\r\n", i)
	}
	r := proto.NewReader(strings.NewReader(sb.String()))
	v, err := r.ReadReply()
	if err != nil {
		t.Fatal(err)
	}
	slice, ok := v.([]interface{})
	if !ok || len(slice) != n {
		t.Fatalf("got %T of len %d, wanted []interface{} of len %d", v, len(slice), n)
	}
	if slice[n-1] != int64(n-1) {
		t.Fatalf("last element = %v, wanted %d", slice[n-1], n-1)
	}
}

func BenchmarkReader_ReadReply_AggregateAboveCap(b *testing.B) {
	// A complete aggregate larger than maxAggregatePrealloc: exercises the
	// append-growth path above the cap, so the preallocation tradeoff
	// stays measurable (see the review on #4403).
	var sb strings.Builder
	n := (1 << 16) + 100
	fmt.Fprintf(&sb, "*%d\r\n", n)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, ":%d\r\n", i)
	}
	reply := []byte(sb.String())
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := proto.NewReader(bytes.NewReader(reply))
		v, err := r.ReadReply()
		if err != nil {
			b.Fatal(err)
		}
		if slice, ok := v.([]interface{}); !ok || len(slice) != n {
			b.Fatalf("got %T of len %d, wanted []interface{} of len %d", v, len(slice), n)
		}
	}
}

func TestReader_ReadMap_NullAndErrorKeys(t *testing.T) {
	t.Run("resp3_null_key", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%2\r\n_\r\n$6\r\nsecret\r\n+k2\r\n+v2\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 2 {
			t.Fatalf("expected len 2, got %d", len(m))
		}
		if m[nil] != "secret" {
			t.Fatalf("expected m[nil] == %q, got %q", "secret", m[nil])
		}
		if m["k2"] != "v2" {
			t.Fatalf("expected m[\"k2\"] == %q, got %q", "v2", m["k2"])
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("resp2_nil_bulk_key_and_nil_value", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%1\r\n$-1\r\n_\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		v, ok := m[nil]
		if !ok || v != nil {
			t.Fatalf("expected m[nil] == nil, got ok=%v, v=%v", ok, v)
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("simple_error_key", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%1\r\n-ERR boom\r\n$6\r\nsecret\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		if m[proto.RedisError("ERR boom")] != "secret" {
			t.Fatalf("expected m[ERR boom] == %q, got %v", "secret", m[proto.RedisError("ERR boom")])
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("blob_error_key_and_error_value", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%1\r\n!8\r\nERR blob\r\n-ERR val\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		if m[proto.RedisError("ERR blob")] != proto.RedisError("ERR val") {
			t.Fatalf("expected m[ERR blob] == ERR val, got %v", m[proto.RedisError("ERR blob")])
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("typed_moved_error_key", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%1\r\n-MOVED 1 127.0.0.1:7000\r\n+val\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		for k, v := range m {
			kErr, ok := k.(error)
			if !ok {
				t.Fatalf("expected key to be error, got %T", k)
			}
			if _, isMoved := proto.IsMovedError(kErr); !isMoved {
				t.Fatalf("expected IsMovedError(kErr) == true, got %v", kErr)
			}
			if v != "val" {
				t.Fatalf("expected value %q, got %v", "val", v)
			}
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("typed_loading_error_key", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader("%1\r\n-LOADING busy\r\n+val\r\n+NEXT\r\n"))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		for k, v := range m {
			kErr, ok := k.(error)
			if !ok {
				t.Fatalf("expected key to be error, got %T", k)
			}
			if !proto.IsLoadingError(kErr) {
				t.Fatalf("expected IsLoadingError(kErr) == true, got %v", kErr)
			}
			if v != "val" {
				t.Fatalf("expected value %q, got %v", "val", v)
			}
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})
}

func TestReader_ReadMap_UnhashableKeyIsFatalUntilReset(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"array_key", "%1\r\n*0\r\n+leaked\r\n+PONG\r\n"},
		{"map_key", "%1\r\n%0\r\n+leaked\r\n+PONG\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := proto.NewReader(strings.NewReader(tc.data))
			_, fatalErr := r.ReadReply()
			if fatalErr == nil {
				t.Fatal("expected fatal error, got nil")
			}
			if !strings.Contains(fatalErr.Error(), "scalar type") {
				t.Fatalf("expected 'scalar type' in error, got %v", fatalErr)
			}

			// Verify unread bytes are not consumed and every subsequent read
			// returns the exact same fatal error.
			if _, err := r.ReadReply(); err != fatalErr {
				t.Fatalf("ReadReply: got %v, want %v", err, fatalErr)
			}
			if _, err := r.ReadString(); err != fatalErr {
				t.Fatalf("ReadString: got %v, want %v", err, fatalErr)
			}
			if _, err := r.ReadInt(); err != fatalErr {
				t.Fatalf("ReadInt: got %v, want %v", err, fatalErr)
			}
			if _, err := r.PeekReplyType(); err != fatalErr {
				t.Fatalf("PeekReplyType: got %v, want %v", err, fatalErr)
			}
			if _, err := r.Peek(1); err != fatalErr {
				t.Fatalf("Peek: got %v, want %v", err, fatalErr)
			}
			if err := r.DiscardNext(); err != fatalErr {
				t.Fatalf("DiscardNext: got %v, want %v", err, fatalErr)
			}
			if _, err := r.ReadRawReply(); err != fatalErr {
				t.Fatalf("ReadRawReply: got %v, want %v", err, fatalErr)
			}
			if _, err := r.ReadRawReplyWriteTo(io.Discard); err != fatalErr {
				t.Fatalf("ReadRawReplyWriteTo: got %v, want %v", err, fatalErr)
			}
			if r.HasBufferedReply() {
				t.Fatal("HasBufferedReply: got true, want false")
			}

			// After Reset, the reader must recover and read replies normally.
			r.Reset(strings.NewReader("+reset\r\n+next\r\n"))
			v1, err := r.ReadReply()
			if err != nil || v1 != "reset" {
				t.Fatalf("ReadReply #1 after reset: got %v (err: %v), want 'reset'", v1, err)
			}
			v2, err := r.ReadReply()
			if err != nil || v2 != "next" {
				t.Fatalf("ReadReply #2 after reset: got %v (err: %v), want 'next'", v2, err)
			}
		})
	}

	t.Run("push_drain_after_unhashable_key", func(t *testing.T) {
		r := proto.NewReader(strings.NewReader(">2\r\n+push\r\n%1\r\n*0\r\n+leaked\r\n+PONG\r\n"))
		_, drainErr := r.ReadReply()
		if drainErr == nil {
			t.Fatal("expected drain error, got nil")
		}
		if !strings.Contains(drainErr.Error(), "scalar type") {
			t.Fatalf("expected 'scalar type' in error, got %v", drainErr)
		}
		s, err := r.ReadString()
		if err != drainErr {
			t.Fatalf("ReadString after drain failure: got %q, err %v; want drainErr %v", s, err, drainErr)
		}
	})
}

func TestReader_ReadMap_NullAndServerErrorWithNilMessage(t *testing.T) {
	testCases := []struct {
		name string
		key  string
	}{
		{"simple error", "-redis: nil\r\n"},
		{"blob error", "!10\r\nredis: nil\r\n"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := "%2\r\n_\r\n+first\r\n" + tc.key + "+second\r\n+NEXT\r\n"
			r := proto.NewReader(strings.NewReader(input))
			reply, err := r.ReadReply()
			if err != nil {
				t.Fatalf("ReadReply: %v", err)
			}
			m, ok := reply.(map[interface{}]interface{})
			if !ok {
				t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
			}
			if len(m) != 2 {
				t.Fatalf("expected len 2, got %d", len(m))
			}
			if m[nil] != "first" {
				t.Fatalf("expected m[nil] == %q, got %v", "first", m[nil])
			}
			if m[proto.RedisError("redis: nil")] != "second" {
				t.Fatalf("expected m[proto.RedisError(\"redis: nil\")] == %q, got %v", "second", m[proto.RedisError("redis: nil")])
			}
			next, err := r.ReadReply()
			if err != nil || next != "NEXT" {
				t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
			}
		})
	}

	t.Run("nil_blob_error_key", func(t *testing.T) {
		input := "%1\r\n!-1\r\n+val\r\n+NEXT\r\n"
		r := proto.NewReader(strings.NewReader(input))
		reply, err := r.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply: %v", err)
		}
		m, ok := reply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", reply)
		}
		if len(m) != 1 {
			t.Fatalf("expected len 1, got %d", len(m))
		}
		if m[nil] != "val" {
			t.Fatalf("expected m[nil] == %q, got %v", "val", m[nil])
		}
		next, err := r.ReadReply()
		if err != nil || next != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", next, err)
		}
	})

	t.Run("map_values_and_slice_elements", func(t *testing.T) {
		mapInput := "%3\r\n+null\r\n_\r\n+serr\r\n-redis: nil\r\n+berr\r\n!10\r\nredis: nil\r\n+NEXT\r\n"
		rMap := proto.NewReader(strings.NewReader(mapInput))
		mapReply, err := rMap.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply (map): %v", err)
		}
		m, ok := mapReply.(map[interface{}]interface{})
		if !ok {
			t.Fatalf("expected map[interface{}]interface{}, got %T", mapReply)
		}
		if len(m) != 3 {
			t.Fatalf("expected len 3, got %d", len(m))
		}
		if m["null"] != nil {
			t.Fatalf("expected m[\"null\"] == nil, got %v", m["null"])
		}
		if m["serr"] != proto.RedisError("redis: nil") {
			t.Fatalf("expected m[\"serr\"] == proto.RedisError(\"redis: nil\"), got %v", m["serr"])
		}
		if m["berr"] != proto.RedisError("redis: nil") {
			t.Fatalf("expected m[\"berr\"] == proto.RedisError(\"redis: nil\"), got %v", m["berr"])
		}
		nextMap, err := rMap.ReadReply()
		if err != nil || nextMap != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", nextMap, err)
		}

		sliceInput := "*3\r\n_\r\n-redis: nil\r\n!10\r\nredis: nil\r\n+NEXT\r\n"
		rSlice := proto.NewReader(strings.NewReader(sliceInput))
		sliceReply, err := rSlice.ReadReply()
		if err != nil {
			t.Fatalf("ReadReply (slice): %v", err)
		}
		elems, ok := sliceReply.([]interface{})
		if !ok {
			t.Fatalf("expected []interface{}, got %T", sliceReply)
		}
		if len(elems) != 3 {
			t.Fatalf("expected len 3, got %d", len(elems))
		}
		if elems[0] != nil {
			t.Fatalf("expected elems[0] == nil, got %v", elems[0])
		}
		if elems[1] != proto.RedisError("redis: nil") {
			t.Fatalf("expected elems[1] == proto.RedisError(\"redis: nil\"), got %v", elems[1])
		}
		if elems[2] != proto.RedisError("redis: nil") {
			t.Fatalf("expected elems[2] == proto.RedisError(\"redis: nil\"), got %v", elems[2])
		}
		nextSlice, err := rSlice.ReadReply()
		if err != nil || nextSlice != "NEXT" {
			t.Fatalf("expected NEXT, got %v (err: %v)", nextSlice, err)
		}
	})
}

func TestReader_ReadReply_TopLevelNilValues(t *testing.T) {
	// ReadReply historically returns the decoder's zero value for -1
	// lengths handled by replyLen, even when the error is Nil.
	for _, tc := range []struct {
		frame string
		want  any
	}{
		{"_", nil}, {"$-1", nil}, {"*-1", nil}, {"!-1", nil},
		{"%-1", map[interface{}]interface{}(nil)},
		{"~-1", []interface{}(nil)}, {">-1", []interface{}(nil)}, {"=-1", ""},
		{"-redis: nil", nil}, {"!10\r\nredis: nil", nil},
	} {
		t.Run(tc.frame, func(t *testing.T) {
			r := proto.NewReader(strings.NewReader(tc.frame + "\r\n+NEXT\r\n"))
			got, err := r.ReadReply()
			if err != proto.Nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ReadReply() = (%#v, %v), want (%#v, proto.Nil)", got, err, tc.want)
			}
			if next, err := r.ReadReply(); err != nil || next != "NEXT" {
				t.Fatalf("next reply = (%v, %v), want (NEXT, nil)", next, err)
			}
		})
	}
}
