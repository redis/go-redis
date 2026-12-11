package redis

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// Server-semantics tests (T-SRV-1 and T-SRV-3..7). They check the
// Redis tracking rules the write barrier and the pipe exemption rely on, against a real
// server, over raw RESP3 connections.
//
// Server selection:
//   - CSC_TSRV_ADDR=host:port uses that server. Variants that change global
//     server state (FLUSHDB, DEBUG SET-ACTIVE-EXPIRE) are skipped.
//   - otherwise a private redis-server from PATH is started on a free port
//     and stopped after the test.
//   - otherwise the tests skip.

type tsrvServer struct {
	addr    string
	private bool
}

func tsrvStart(t *testing.T) tsrvServer {
	t.Helper()
	if addr := os.Getenv("CSC_TSRV_ADDR"); addr != "" {
		return tsrvServer{addr: addr}
	}
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		// Fall back to the suite's standalone server (REDIS_PORT, default
		// 6380) as a shared, non-private server.
		port := os.Getenv("REDIS_PORT")
		if port == "" {
			port = "6380"
		}
		addr := "127.0.0.1:" + port
		if c, derr := net.DialTimeout("tcp", addr, time.Second); derr == nil {
			_ = c.Close()
			return tsrvServer{addr: addr}
		}
		t.Skipf("T-SRV: no redis-server in PATH, CSC_TSRV_ADDR not set, nothing on %s", addr)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1",
		"--save", "", "--appendonly", "no", "--enable-debug-command", "yes")
	if err := cmd.Start(); err != nil {
		t.Skipf("T-SRV: cannot start redis-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	addr := "127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if c, err := net.Dial("tcp", addr); err == nil {
			_ = c.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("T-SRV: redis-server did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return tsrvServer{addr: addr, private: true}
}

type tsrvConn struct {
	t  *testing.T
	nc net.Conn
	rd *proto.Reader
}

func (s tsrvServer) dial(t *testing.T) *tsrvConn {
	t.Helper()
	nc, err := net.Dial("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	c := &tsrvConn{t: t, nc: nc, rd: proto.NewReader(bufio.NewReader(nc))}
	c.do("HELLO", "3")
	return c
}

func respCommand(args ...string) string {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		b.WriteString(respBulk(a))
	}
	return b.String()
}

// send writes commands in one write without reading.
func (c *tsrvConn) send(cmds ...[]string) {
	c.t.Helper()
	var b strings.Builder
	for _, cmd := range cmds {
		b.WriteString(respCommand(cmd...))
	}
	if _, err := c.nc.Write([]byte(b.String())); err != nil {
		c.t.Fatal(err)
	}
}

// frame reads one frame: "push:<name> <payload>" or "reply:<value>".
func (c *tsrvConn) frame(timeout time.Duration) (string, error) {
	_ = c.nc.SetReadDeadline(time.Now().Add(timeout))
	typ, err := c.rd.PeekReplyType()
	if err != nil {
		return "", err
	}
	v, err := c.rd.ReadReply()
	var rerr proto.RedisError
	if err != nil && !errors.As(err, &rerr) && err != Nil {
		return "", err
	}
	if err == Nil {
		v = nil
	} else if err != nil {
		v = "ERR:" + err.Error()
	}
	if typ == proto.RespPush {
		parts, _ := v.([]interface{})
		if len(parts) == 2 {
			return fmt.Sprintf("push:%v %v", parts[0], tsrvPayload(parts[1])), nil
		}
		return fmt.Sprintf("push:%v", v), nil
	}
	return fmt.Sprintf("reply:%v", tsrvPayload(v)), nil
}

func tsrvPayload(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return "nil"
	case []interface{}:
		s := make([]string, len(x))
		for i, e := range x {
			s[i] = tsrvPayload(e)
		}
		return "[" + strings.Join(s, " ") + "]"
	default:
		return fmt.Sprint(x)
	}
}

// expect reads len(want) frames and compares them in order.
func (c *tsrvConn) expect(want ...string) {
	c.t.Helper()
	var got []string
	for range want {
		f, err := c.frame(2 * time.Second)
		if err != nil {
			c.t.Fatalf("after %q: %v (want %q)", got, err, want)
		}
		got = append(got, f)
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		c.t.Fatalf("stream:\n got  %q\n want %q", got, want)
	}
}

// expectNothing asserts that no frame arrives within a short wait.
func (c *tsrvConn) expectNothing() {
	c.t.Helper()
	if f, err := c.frame(100 * time.Millisecond); err == nil {
		c.t.Fatalf("unexpected frame %q", f)
	}
}

// do sends one command and returns its reply frame.
func (c *tsrvConn) do(args ...string) string {
	c.t.Helper()
	c.send(args)
	f, err := c.frame(2 * time.Second)
	if err != nil {
		c.t.Fatalf("%v: %v", args, err)
	}
	return f
}

type tsrvMode struct {
	name  string
	track []string
	optin bool
}

var tsrvModes = []tsrvMode{
	{"plain", []string{"CLIENT", "TRACKING", "ON"}, false},
	{"optin", []string{"CLIENT", "TRACKING", "ON", "OPTIN"}, true},
	{"optout", []string{"CLIENT", "TRACKING", "ON", "OPTOUT"}, false},
}

func (c *tsrvConn) track(m tsrvMode) {
	c.t.Helper()
	if f := c.do(m.track...); f != "reply:OK" {
		c.t.Fatalf("tracking: %s", f)
	}
}

// read sends a tracked read (with CLIENT CACHING YES in OPT-IN) and returns
// the read's reply.
func (c *tsrvConn) read(m tsrvMode, args ...string) string {
	c.t.Helper()
	if m.optin {
		if f := c.do("CLIENT", "CACHING", "YES"); f != "reply:OK" {
			c.t.Fatalf("caching: %s", f)
		}
	}
	return c.do(args...)
}

// sendRead is read without waiting; it returns the frames to expect before
// the read's own reply.
func (c *tsrvConn) sendRead(m tsrvMode, args ...string) []string {
	if m.optin {
		c.send([]string{"CLIENT", "CACHING", "YES"}, args)
		return []string{"reply:OK"}
	}
	c.send(args)
	return nil
}

func tsrvKey(t *testing.T, name string) string {
	return fmt.Sprintf("tsrv:%s:%d", name, time.Now().UnixNano())
}

func tsrvPush(key string) string { return "push:invalidate [" + key + "]" }

// T-SRV-1: the writer's own push follows its reply.
func TestRedisSelfInvalidationAfterReply(t *testing.T) {
	srv := tsrvStart(t)
	type variant struct {
		name    string
		mode    tsrvMode
		private bool
		write   [][]string
		replies []string // replies before the push
		push    func(k string) string
		// pushFirst: the push precedes the writer's reply. FLUSHDB sends its
		// null push to every tracking conn at once, the writer included; it
		// is not deferred like a key invalidation (measured on 8.2).
		pushFirst bool
	}
	for _, v := range []variant{
		{name: "set", mode: tsrvModes[0], write: [][]string{{"SET", "K", "v2"}}, replies: []string{"reply:OK"}},
		{name: "del", mode: tsrvModes[0], write: [][]string{{"DEL", "K"}}, replies: []string{"reply:1"}},
		{
			name: "multi", mode: tsrvModes[0], write: [][]string{{"MULTI"}, {"SET", "K", "v2"}, {"EXEC"}},
			replies: []string{"reply:OK", "reply:QUEUED", "reply:[OK]"},
		},
		{
			name: "eval", mode: tsrvModes[0], write: [][]string{{"EVAL", "redis.call('set', KEYS[1], 'x')", "1", "K"}},
			replies: []string{"reply:nil"},
		},
		{
			name: "flushdb", mode: tsrvModes[0], private: true, write: [][]string{{"FLUSHDB"}}, replies: []string{"reply:OK"},
			push: func(string) string { return "push:invalidate nil" }, pushFirst: true,
		},
		{name: "optin-set", mode: tsrvModes[1], write: [][]string{{"SET", "K", "v2"}}, replies: []string{"reply:OK"}},
	} {
		t.Run(v.name, func(t *testing.T) {
			if v.private && !srv.private {
				t.Skip("changes global server state; needs the private server")
			}
			k := tsrvKey(t, v.name)
			x := srv.dial(t)
			x.do("SET", k, "v1")
			x.track(v.mode)
			if f := x.read(v.mode, "GET", k); f != "reply:v1" {
				t.Fatalf("GET = %s", f)
			}
			cmds := make([][]string, 0, len(v.write)+1)
			for _, w := range v.write {
				w = append([]string(nil), w...)
				for i := range w {
					if w[i] == "K" {
						w[i] = k
					}
				}
				cmds = append(cmds, w)
			}
			cmds = append(cmds, []string{"PING"})
			x.send(cmds...)
			push := tsrvPush(k)
			if v.push != nil {
				push = v.push(k)
			}
			if v.pushFirst {
				x.expect(append(append([]string{push}, v.replies...), "reply:PONG")...)
				return
			}
			x.expect(append(append(v.replies, push), "reply:PONG")...)
		})
	}
}

// T-SRV-3: one modification consumes the arming; the next sends nothing.
func TestRedisTrackingOneShot(t *testing.T) {
	srv := tsrvStart(t)
	for _, m := range tsrvModes {
		t.Run(m.name, func(t *testing.T) {
			k := tsrvKey(t, "oneshot")
			x, b := srv.dial(t), srv.dial(t)
			x.track(m)
			x.read(m, "GET", k)
			b.do("SET", k, "1")
			b.do("SET", k, "2")
			x.send([]string{"PING"})
			x.expect(tsrvPush(k), "reply:PONG")
			x.expectNothing()
		})
	}
}

// T-SRV-4: a re-read sent before the push is read gets push, then the new
// value, and arms the conn again.
func TestRedisRereadBeforePushRead(t *testing.T) {
	srv := tsrvStart(t)
	for _, m := range tsrvModes {
		t.Run(m.name, func(t *testing.T) {
			k := tsrvKey(t, "reread")
			x, b := srv.dial(t), srv.dial(t)
			x.track(m)
			if f := x.read(m, "GET", k); f != "reply:nil" {
				t.Fatalf("GET = %s", f)
			}
			b.do("SET", k, "1")
			pre := x.sendRead(m, "GET", k)
			// The push was queued on X when B's SET ran, before X's re-read.
			want := append([]string{tsrvPush(k)}, pre...)
			x.expect(append(want, "reply:1")...)
			b.do("SET", k, "2")
			x.send([]string{"PING"})
			x.expect(tsrvPush(k), "reply:PONG")
		})
	}
}

// T-SRV-5: a multi-key modification sends one push per armed key.
func TestRedisTrackingMultiKey(t *testing.T) {
	srv := tsrvStart(t)
	for _, m := range tsrvModes {
		for _, w := range []string{"mset", "del", "mset-one-read"} {
			t.Run(m.name+"/"+w, func(t *testing.T) {
				a, bk := tsrvKey(t, "mk-a"), tsrvKey(t, "mk-b")
				x, b := srv.dial(t), srv.dial(t)
				b.do("MSET", a, "0", bk, "0")
				x.track(m)
				if w == "mset-one-read" {
					x.read(m, "GET", a)
				} else {
					x.read(m, "MGET", a, bk)
				}
				if w == "del" {
					b.do("DEL", a, bk)
				} else {
					b.do("MSET", a, "1", bk, "1")
				}
				x.send([]string{"PING"})
				if w == "mset-one-read" {
					x.expect(tsrvPush(a), "reply:PONG")
					return
				}
				var got []string
				for i := 0; i < 3; i++ {
					f, err := x.frame(2 * time.Second)
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, f)
				}
				if got[2] != "reply:PONG" {
					t.Fatalf("stream %q", got)
				}
				pushes := got[:2]
				sort.Strings(pushes)
				want := []string{tsrvPush(a), tsrvPush(bk)}
				sort.Strings(want)
				if strings.Join(pushes, "|") != strings.Join(want, "|") {
					t.Fatalf("pushes %q, want one per key %q", pushes, want)
				}
			})
		}
	}
}

// T-SRV-6: a push for a foreign write precedes the reply of a later read on
// the armed conn (stream order, S1).
func TestRedisPushOrderOtherWriter(t *testing.T) {
	srv := tsrvStart(t)
	for _, m := range tsrvModes {
		t.Run(m.name, func(t *testing.T) {
			k, j := tsrvKey(t, "order-k"), tsrvKey(t, "order-j")
			x, b := srv.dial(t), srv.dial(t)
			x.track(m)
			x.read(m, "GET", k)
			b.do("SET", k, "1")
			pre := x.sendRead(m, "GET", j)
			want := append([]string{tsrvPush(k)}, pre...)
			x.expect(append(want, "reply:nil")...)
		})
	}
}

// T-SRV-7 (fixed per review F8): arm with a read first and stop active
// expiry, so the key expires lazily inside the second read. The push follows
// that read's reply, and the nil read arms the conn again.
func TestRedisLazyExpireSelfPush(t *testing.T) {
	srv := tsrvStart(t)
	if !srv.private {
		t.Skip("needs DEBUG SET-ACTIVE-EXPIRE; runs only on the private server")
	}
	admin := srv.dial(t)
	if f := admin.do("DEBUG", "SET-ACTIVE-EXPIRE", "0"); f != "reply:OK" {
		t.Skipf("DEBUG SET-ACTIVE-EXPIRE unavailable: %s", f)
	}
	t.Cleanup(func() { admin.do("DEBUG", "SET-ACTIVE-EXPIRE", "1") })
	for _, m := range tsrvModes {
		t.Run(m.name, func(t *testing.T) {
			k := tsrvKey(t, "lazy")
			x, b := srv.dial(t), srv.dial(t)
			b.do("SET", k, "v", "PX", "100")
			x.track(m)
			if f := x.read(m, "GET", k); f != "reply:v" {
				t.Fatalf("GET = %s", f)
			}
			time.Sleep(200 * time.Millisecond)
			pre := x.sendRead(m, "GET", k)
			x.expect(append(pre, "reply:nil", tsrvPush(k))...)
			b.do("SET", k, "w")
			x.send([]string{"PING"})
			x.expect(tsrvPush(k), "reply:PONG")
		})
	}
}

// tsrvTrackedKeys returns INFO stats tracking_total_keys (server-wide).
func tsrvTrackedKeys(t *testing.T, srv tsrvServer) int {
	t.Helper()
	f := srv.dial(t).do("INFO", "stats")
	for _, line := range strings.Split(f, "\r\n") {
		if v, ok := strings.CutPrefix(line, "tracking_total_keys:"); ok {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatalf("no tracking_total_keys in INFO stats: %.200q", f)
	return 0
}

// T-SRV-8: OPT-IN on a pipelined stream, as the pipeline-pool conns use it.
// CLIENT CACHING YES then GET k in one write: the stream is +OK, then the
// reply; a foreign SET k later puts the push before the next reply. A GET j
// without the prefix arms nothing. CLIENT CACHING NO is an error on an OPTIN
// conn and leaves the stream in sync. FLUSHDB sends a null push to an OPTIN
// conn that armed nothing.
func TestRedisOptInPipe(t *testing.T) {
	srv := tsrvStart(t)
	k, j := tsrvKey(t, "optin-k"), tsrvKey(t, "optin-j")
	x, b := srv.dial(t), srv.dial(t)
	x.track(tsrvModes[1])
	x.send([]string{"CLIENT", "CACHING", "YES"}, []string{"GET", k}, []string{"GET", j})
	x.expect("reply:OK", "reply:nil", "reply:nil")
	b.do("SET", j, "1")
	b.do("SET", k, "1")
	x.send([]string{"PING"})
	x.expect(tsrvPush(k), "reply:PONG")
	x.expectNothing()

	if f := x.do("CLIENT", "CACHING", "NO"); !strings.HasPrefix(f, "reply:ERR:") {
		t.Fatalf("CLIENT CACHING NO on an OPTIN conn = %s, want an error", f)
	}
	if f := x.do("PING"); f != "reply:PONG" {
		t.Fatalf("stream out of sync after the rejected prefix: %s", f)
	}

	if !srv.private {
		return
	}
	j2 := tsrvKey(t, "optin-j2")
	before := tsrvTrackedKeys(t, srv)
	if f := x.do("GET", j2); f != "reply:nil" {
		t.Fatalf("GET = %s", f)
	}
	if got := tsrvTrackedKeys(t, srv); got != before {
		t.Fatalf("an unprefixed OPTIN read changed tracking_total_keys %d -> %d", before, got)
	}
	b.do("FLUSHDB")
	x.send([]string{"PING"})
	x.expect("push:invalidate nil", "reply:PONG")
}
