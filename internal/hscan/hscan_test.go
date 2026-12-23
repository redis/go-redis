package hscan

import (
	"errors"
	"math"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/util"
)

type data struct {
	Omit  string `redis:"-"`
	Empty string

	String  string  `redis:"string"`
	Bytes   []byte  `redis:"byte"`
	Int     int     `redis:"int"`
	Int8    int8    `redis:"int8"`
	Int16   int16   `redis:"int16"`
	Int32   int32   `redis:"int32"`
	Int64   int64   `redis:"int64"`
	Uint    uint    `redis:"uint"`
	Uint8   uint8   `redis:"uint8"`
	Uint16  uint16  `redis:"uint16"`
	Uint32  uint32  `redis:"uint32"`
	Uint64  uint64  `redis:"uint64"`
	Float   float32 `redis:"float"`
	Float64 float64 `redis:"float64"`
	Bool    bool    `redis:"bool"`
	BoolRef *bool   `redis:"boolRef"`
}

type TimeRFC3339Nano struct {
	time.Time
}

func (t *TimeRFC3339Nano) ScanRedis(s string) (err error) {
	t.Time, err = time.Parse(time.RFC3339Nano, s)
	return
}

type TimeData struct {
	Name string           `redis:"name"`
	Time *TimeRFC3339Nano `redis:"login"`
}

type binaryUnmarshaler struct {
	s string
}

func (b *binaryUnmarshaler) UnmarshalBinary(data []byte) error {
	b.s = string(data)
	return nil
}

type BinaryData struct {
	Binary *binaryUnmarshaler `redis:"binary"`
}

// inPlaceUnmarshaler decodes in place, which both encoding.BinaryUnmarshaler
// and encoding.TextUnmarshaler allow: their contracts only forbid RETAINING
// the slice, not writing to it (base64.Decode(b, b) is the canonical example).
type inPlaceUnmarshaler struct {
	s string
}

func (u *inPlaceUnmarshaler) UnmarshalBinary(data []byte) error {
	lowerInPlace(data)
	u.s = string(data)
	return nil
}

type inPlaceTextUnmarshaler struct {
	s string
}

func (u *inPlaceTextUnmarshaler) UnmarshalText(data []byte) error {
	lowerInPlace(data)
	u.s = string(data)
	return nil
}

func lowerInPlace(b []byte) {
	for i := range b {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
}

type InPlaceData struct {
	Binary *inPlaceUnmarshaler     `redis:"binary"`
	Text   *inPlaceTextUnmarshaler `redis:"text"`
}

type i []interface{}

func TestScanInvalidArgs(t *testing.T) {
	var d data

	if err := Scan(&d, i{}, i{}); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}
	if !reflect.DeepEqual(d, data{}) {
		t.Errorf("Scan() = %+v, want empty data", d)
	}

	if err := Scan(&d, i{"key"}, i{}); err == nil {
		t.Error("Scan() expected error for mismatched keys and values")
	}

	if err := Scan(&d, i{"key"}, i{"1", "2"}); err == nil {
		t.Error("Scan() expected error for extra values")
	}

	if err := Scan(nil, i{"key", "1"}, i{}); err == nil {
		t.Error("Scan() expected error for nil destination")
	}

	var m map[string]interface{}

	if err := Scan(&m, i{"key"}, i{"1"}); err == nil {
		t.Error("Scan() expected error for nil map")
	}

	if err := Scan(data{}, i{"key"}, i{"1"}); err == nil {
		t.Error("Scan() expected error for non-pointer destination")
	}

	if err := Scan(data{}, i{"key", "string"}, i{nil, nil}); err == nil {
		t.Error("Scan() expected error for invalid destination and values")
	}
}

func TestScanNumberOutOfRange(t *testing.T) {
	f := func(v uint64) string {
		return strconv.FormatUint(v, 10) + "1"
	}
	keys := i{"int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64", "float", "float64"}
	vals := i{
		f(math.MaxInt8), f(math.MaxInt16), f(math.MaxInt32), f(math.MaxInt64),
		f(math.MaxUint8), f(math.MaxUint16), f(math.MaxUint32), strconv.FormatUint(math.MaxUint64, 10) + "1",
		"13.4028234663852886e+38", "11.79769313486231570e+308",
	}
	for k, v := range keys {
		var d data
		if err := Scan(&d, i{v}, i{vals[k]}); err == nil {
			t.Errorf("Scan(%q, %q) expected an out-of-range error, got nil", v, vals[k])
		}
	}

	// success
	f = func(v uint64) string {
		return strconv.FormatUint(v, 10)
	}
	keys = i{"int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64", "float", "float64"}
	vals = i{
		f(math.MaxInt8), f(math.MaxInt16), f(math.MaxInt32), f(math.MaxInt64),
		f(math.MaxUint8), f(math.MaxUint16), f(math.MaxUint32), strconv.FormatUint(math.MaxUint64, 10),
		"3.40282346638528859811704183484516925440e+38", "1.797693134862315708145274237317043567981e+308",
	}
	var d data

	if err := Scan(&d, keys, vals); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}

	want := data{
		Int8:    math.MaxInt8,
		Int16:   math.MaxInt16,
		Int32:   math.MaxInt32,
		Int64:   math.MaxInt64,
		Uint8:   math.MaxUint8,
		Uint16:  math.MaxUint16,
		Uint32:  math.MaxUint32,
		Uint64:  math.MaxUint64,
		Float:   math.MaxFloat32,
		Float64: math.MaxFloat64,
	}

	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() = %+v, want %+v", d, want)
	}
}

func TestScanValidValues(t *testing.T) {
	var d data

	// non-tagged fields.
	if err := Scan(&d, i{"key"}, i{"value"}); err != nil {
		t.Errorf("Scan() unexpected error for non-tagged field: %v", err)
	}
	if !reflect.DeepEqual(d, data{}) {
		t.Errorf("Scan() = %+v, want empty data for non-tagged field", d)
	}

	keys := i{"string", "byte", "int", "int64", "uint", "uint64", "float", "float64", "bool", "boolRef"}
	vals := i{
		"str!", "bytes!", "123", "123456789123456789", "456", "987654321987654321",
		"123.456", "123456789123456789.987654321987654321", "1", "1",
	}

	if err := Scan(&d, keys, vals); err != nil {
		t.Errorf("Scan() unexpected error for valid values: %v", err)
	}
	want := data{
		String:  "str!",
		Bytes:   []byte("bytes!"),
		Int:     123,
		Int64:   123456789123456789,
		Uint:    456,
		Uint64:  987654321987654321,
		Float:   123.456,
		Float64: 1.2345678912345678e+17,
		Bool:    true,
		BoolRef: util.ToPtr(true),
	}
	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() = %+v, want %+v", d, want)
	}

	// Scan a different type with the same values to test that
	// the struct spec maps don't conflict.
	type data2 struct {
		String string  `redis:"string"`
		Bytes  []byte  `redis:"byte"`
		Int    int     `redis:"int"`
		Uint   uint    `redis:"uint"`
		Float  float32 `redis:"float"`
		Bool   bool    `redis:"bool"`
	}
	var d2 data2
	if err := Scan(&d2, keys, vals); err != nil {
		t.Errorf("Scan() unexpected error for data2: %v", err)
	}

	want2 := data2{
		String: "str!",
		Bytes:  []byte("bytes!"),
		Int:    123,
		Uint:   456,
		Float:  123.456,
		Bool:   true,
	}

	if !reflect.DeepEqual(d2, want2) {
		t.Errorf("Scan() data2 = %+v, want %+v", d2, want2)
	}

	if err := Scan(&d, i{"string", "float", "bool"}, i{"", "1", "t"}); err != nil {
		t.Errorf("Scan() unexpected error when updating fields: %v", err)
	}

	want = data{
		String:  "",
		Bytes:   []byte("bytes!"),
		Int:     123,
		Int64:   123456789123456789,
		Uint:    456,
		Uint64:  987654321987654321,
		Float:   1.0,
		Float64: 1.2345678912345678e+17,
		Bool:    true,
		BoolRef: util.ToPtr(true),
	}

	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() after updating fields = %+v, want %+v", d, want)
	}
}

func TestScanOmitsUntaggedFields(t *testing.T) {
	var d data

	if err := Scan(&d, i{"empty", "omit", "string"}, i{"value", "value", "str!"}); err != nil {
		t.Errorf("Scan() unexpected error when skipping untagged fields: %v", err)
	}
	want := data{
		String: "str!",
	}
	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() data = %+v, want %+v", d, want)
	}
}

func TestScanRemainingFieldsAfterBadValue(t *testing.T) {
	var d data

	if err := Scan(&d, i{"bool", "string", "int"}, i{"-1", "str!", "123"}); err == nil {
		t.Error("Scan() expected an error for invalid bool value, got nil")
	}

	want := data{
		String: "str!",
		Int:    123,
	}

	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() data = %+v, want %+v", d, want)
	}
}

func TestScanNilPointersOnBadValues(t *testing.T) {
	var d data
	if err := Scan(&d, i{"boolRef"}, i{"abc"}); err == nil {
		t.Errorf("Scan() expected an error for invalid boolRef value %q, got nil", "abc")
	}
	if d.BoolRef != nil {
		t.Errorf("Scan() BoolRef = %v, want nil", d.BoolRef)
	}

	var td TimeData
	if err := Scan(&td, i{"login"}, i{"abc"}); err == nil {
		t.Errorf("Scan() expected an error for invalid login value %q, got nil", "abc")
	}
	if td.Time != nil {
		t.Errorf("Scan() Time = %v, want nil", td.Time)
	}
}

func TestScanReturnsFirstError(t *testing.T) {
	type withUintptr struct {
		A int     `redis:"a"`
		P uintptr `redis:"p"`
	}
	type withUnexported struct {
		A int    `redis:"a"`
		b string `redis:"b"`
	}
	type withUnexportedPtr struct {
		A int     `redis:"a"`
		b *string `redis:"b"`
	}
	type withUnexportedBytes struct {
		A int    `redis:"a"`
		b []byte `redis:"b"`
	}
	type withString struct {
		A int    `redis:"a"`
		B string `redis:"b"`
	}

	for _, dst := range []interface{}{
		&withUintptr{}, &withUnexported{}, &withUnexportedPtr{},
		&withUnexportedBytes{}, &withString{},
	} {
		err := Scan(dst, i{"a", "b", "p"}, i{"x", "1", "1"})
		if err == nil {
			t.Errorf("Scan(%T) expected an error for invalid field A, got nil", dst)
			continue
		}
		if !strings.Contains(err.Error(), ".A of type int") {
			t.Errorf("Scan(%T) error = %q, want substring %q",
				dst, err.Error(), ".A of type int")
		}
	}

	var u withUnexported
	if err := Scan(&u, i{"b"}, i{"1"}); err == nil {
		t.Errorf("Scan() expected error for unexported field b, got nil")
	}
	if u.b != "" {
		t.Errorf("Scan() unexported field b = %q, want empty string", u.b)
	}
}

func TestScanInvalidValues(t *testing.T) {
	tests := []struct {
		field string
		value string
	}{
		{"int", "a"},
		{"uint", "a"},
		{"uint", ""},
		{"float", "b"},
		{"bool", "-1"},
		{"bool", ""},
		{"bool", "123"},
	}

	for _, tt := range tests {
		var d data

		if err := Scan(&d, i{tt.field}, i{tt.value}); err == nil {
			t.Errorf("Scan(%q, %q) expected an error, got nil",
				tt.field, tt.value)
		}
	}
}

func TestScanContinuesAfterFirstFailure(t *testing.T) {
	var d data

	keys := i{"bool", "string", "int"}
	vals := i{"-1", "foobar", "123"}

	err := Scan(&d, keys, vals)
	if err == nil {
		t.Error("Scan() expected an error for invalid bool value, got nil")
	}
	want := data{
		Bool:   false,
		String: "foobar",
		Int:    123,
	}
	if !reflect.DeepEqual(d, want) {
		t.Errorf("Scan() = %+v, want %+v", d, want)
	}
}

func TestScanCustomScanner(t *testing.T) {
	var td TimeData

	now := time.Now()

	if err := Scan(&td, i{"name", "login"}, i{"hello", now.Format(time.RFC3339Nano)}); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}

	if td.Name != "hello" {
		t.Errorf("Scan() Name = %q, want %q", td.Name, "hello")
	}

	if td.Time == nil {
		t.Error("Scan() Time = nil, want non-nil")
		return
	}

	if td.Time.UnixNano() != now.UnixNano() {
		t.Errorf("Scan() UnixNano = %d, want %d", td.Time.UnixNano(), now.UnixNano())
	}

	if got, want := td.Time.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano); got != want {
		t.Errorf("Scan() formatted time = %q, want %q", got, want)
	}
}

func TestScanTimeRFC3339Nano(t *testing.T) {
	type TimeTime struct {
		Time time.Time `redis:"time"`
	}

	now := time.Now()

	var tt TimeTime

	if err := Scan(&tt, i{"time"}, i{now.Format(time.RFC3339Nano)}); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}

	if got, want := tt.Time.Unix(), now.Unix(); got != want {
		t.Errorf("Scan() Unix time = %d, want %d", got, want)
	}
}

func TestScanBinaryUnmarshaler(t *testing.T) {
	var bd BinaryData

	if err := Scan(&bd, i{"binary"}, i{"hello"}); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}

	if bd.Binary == nil {
		t.Error("Scan() Binary = nil, want non-nil")
		return
	}

	if bd.Binary.s != "hello" {
		t.Errorf("Scan() Binary.s = %q, want %q", bd.Binary.s, "hello")
	}
}

func TestScanInPlaceUnmarshalerInputSafety(t *testing.T) {
	// Built at run time so the write lands on heap memory: a string in
	// read-only memory faults the process instead, which a spec cannot
	// assert on.
	val := string([]byte("HELLO"))

	var d InPlaceData

	if err := Scan(&d, i{"binary", "text"}, i{val, val}); err != nil {
		t.Errorf("Scan() unexpected error: %v", err)
	}

	if d.Binary == nil {
		t.Error("Scan() Binary = nil, want non-nil")
	} else if d.Binary.s != "hello" {
		t.Errorf("Scan() Binary.s = %q, want %q", d.Binary.s, "hello")
	}

	if d.Text == nil {
		t.Error("Scan() Text = nil, want non-nil")
	} else if d.Text.s != "hello" {
		t.Errorf("Scan() Text.s = %q, want %q", d.Text.s, "hello")
	}

	if val != "HELLO" {
		t.Errorf("Scan() original input = %q, want %q", val, "HELLO")
	}
}

func TestScanIPRawBytesAndText(t *testing.T) {
	type ipData struct {
		IP net.IP `redis:"ip"`
	}

	// HSET stores a net.IP as its raw bytes.
	for _, ip := range []net.IP{
		net.IPv4(10, 1, 2, 3).To4(),
		net.ParseIP("2001:db8::1"),
	} {
		var d ipData

		if err := Scan(&d, i{"ip"}, i{string(ip)}); err != nil {
			t.Errorf("Scan() unexpected error for raw IP %v: %v", ip, err)
			continue
		}

		if !d.IP.Equal(ip) {
			t.Errorf("Scan() IP = %v, want %v", d.IP, ip)
		}
	}

	var d ipData

	if err := Scan(&d, i{"ip"}, i{"10.1.2.3"}); err != nil {
		t.Errorf("Scan() unexpected error for IPv4 text: %v", err)
	}
	if got := d.IP.String(); got != "10.1.2.3" {
		t.Errorf("Scan() IP = %q, want %q", got, "10.1.2.3")
	}

	// A 4-byte value that is also valid text is read as text.
	if err := Scan(&d, i{"ip"}, i{"1::1"}); err != nil {
		t.Errorf("Scan() unexpected error for IPv6 text: %v", err)
	}
	if got := d.IP.String(); got != "1::1" {
		t.Errorf("Scan() IP = %q, want %q", got, "1::1")
	}

	if err := Scan(&d, i{"ip"}, i{"not an ip"}); err == nil {
		t.Error("Scan() expected error for invalid IP, got nil")
	}
}

func TestScanBinaryMarshaledTextUnmarshaler(t *testing.T) {
	type addrData struct {
		Addr     netip.Addr      `redis:"addr"`
		AddrPort netip.AddrPort  `redis:"addrport"`
		Prefix   *netip.Prefix   `redis:"prefix"`
		Raw      binaryOnlyValue `redis:"raw"`
	}

	addr := netip.MustParseAddr("2001:db8::1")
	addrPort := netip.MustParseAddrPort("10.1.2.3:6379")
	prefix := netip.MustParsePrefix("10.0.0.0/8")

	// HSET stores these with MarshalBinary (proto.Writer), not as text.
	marshal := func(m interface{ MarshalBinary() ([]byte, error) }) string {
		b, err := m.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary() error: %v", err)
		}
		return string(b)
	}

	var d addrData
	err := Scan(&d,
		i{"addr", "addrport", "prefix", "raw"},
		i{marshal(addr), marshal(addrPort), marshal(prefix), "\x00\x01\x02"},
	)
	if err != nil {
		t.Fatalf("Scan() unexpected error: %v", err)
	}
	if d.Addr != addr {
		t.Errorf("Scan() Addr = %v, want %v", d.Addr, addr)
	}
	if d.AddrPort != addrPort {
		t.Errorf("Scan() AddrPort = %v, want %v", d.AddrPort, addrPort)
	}
	if d.Prefix == nil || *d.Prefix != prefix {
		t.Errorf("Scan() Prefix = %v, want %v", d.Prefix, prefix)
	}
	if d.Raw.b != "\x00\x01\x02" {
		t.Errorf("Scan() Raw = %q, want %q", d.Raw.b, "\x00\x01\x02")
	}

	// Text still scans as before.
	if err := Scan(&d, i{"addr"}, i{"10.1.2.3"}); err != nil {
		t.Errorf("Scan() unexpected error for text: %v", err)
	}
	if want := netip.MustParseAddr("10.1.2.3"); d.Addr != want {
		t.Errorf("Scan() Addr = %v, want %v", d.Addr, want)
	}

	// A value that is not text but has a valid binary length is read as
	// binary, as net.IP does for 4 and 16 bytes.
	if err := Scan(&d, i{"addr"}, i{"abcd"}); err != nil {
		t.Errorf("Scan() unexpected error for 4 bytes: %v", err)
	}
	if want := netip.AddrFrom4([4]byte{'a', 'b', 'c', 'd'}); d.Addr != want {
		t.Errorf("Scan() Addr = %v, want %v", d.Addr, want)
	}

	// A value neither form accepts keeps the UnmarshalText error.
	err = Scan(&d, i{"addr"}, i{"not an address"})
	if err == nil {
		t.Fatal("Scan() expected error for invalid value, got nil")
	}
	if want := new(netip.Addr).UnmarshalText([]byte("not an address")); err.Error() != want.Error() {
		t.Errorf("Scan() error = %q, want %q", err, want)
	}
}

// binaryOnlyValue accepts any bytes as binary but only "ok" as text.
type binaryOnlyValue struct {
	b string
}

func (v *binaryOnlyValue) UnmarshalText(data []byte) error {
	if string(data) != "ok" {
		return errors.New("binaryOnlyValue: invalid text")
	}
	v.b = string(data)
	return nil
}

func (v *binaryOnlyValue) UnmarshalBinary(data []byte) error {
	v.b = string(data)
	return nil
}
