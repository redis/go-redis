package redis

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9/internal/pool"

	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// With cluster-preferred-endpoint-type unknown-endpoint, MOVED and ASK carry
// no host ("MOVED 0 :6380"), and the client is expected to reuse the host of
// the node that sent the redirect. The nodes listen on 127.0.0.2 so that
// dialing ":port", which goes to the local default address, fails.
func TestClusterRedirectEmptyHost(t *testing.T) {
	if ln, err := net.Listen("tcp", "127.0.0.2:0"); err != nil {
		t.Skipf("127.0.0.2 is not available: %v", err)
	} else {
		_ = ln.Close()
	}

	for _, redirect := range []string{"MOVED", "ASK"} {
		for _, mode := range []string{"", "pipeline", "cursor"} {
			name := redirect
			if mode != "" {
				name += "/" + mode
			}
			t.Run(name, func(t *testing.T) {
				var targetGets atomic.Int32
				target := newRedirectTestServer(t, func(args []string) string {
					switch args[0] {
					case "get":
						targetGets.Add(1)
						return "$2\r\nok\r\n"
					case "ft.cursor":
						targetGets.Add(1)
						return "%0\r\n"
					case "hello":
						return "%0\r\n"
					}
					return "+OK\r\n"
				})
				_, targetPort, _ := net.SplitHostPort(target)

				var source string
				source = newRedirectTestServer(t, func(args []string) string {
					switch {
					case args[0] == "get" || args[0] == "ft.cursor":
						return "-" + redirect + " 0 :" + targetPort + "\r\n"
					case args[0] == "hello":
						return "%0\r\n"
					case args[0] == "cluster" && args[1] == "shards":
						return "-ERR unknown subcommand\r\n"
					case args[0] == "cluster" && args[1] == "slots":
						host, port, _ := net.SplitHostPort(source)
						return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$%d\r\n%s\r\n:%s\r\n", len(host), host, port)
					}
					return "+OK\r\n"
				})

				client := NewClusterClient(&ClusterOptions{
					Addrs:                    []string{source},
					Protocol:                 3,
					DisableIdentity:          true,
					MaxRedirects:             1,
					MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				})
				t.Cleanup(func() { _ = client.Close() })

				ctx := context.Background()
				switch mode {
				case "cursor":
					// FT.CURSOR picks its node itself rather than in process.
					if err := client.FTCursorRead(ctx, "idx", 1, 0).Err(); err != nil {
						t.Fatalf("FTCursorRead() = %v; want nil", err)
					}
				case "pipeline":
					var get *StringCmd
					_, _ = client.Pipelined(ctx, func(pipe Pipeliner) error {
						get = pipe.Get(ctx, "key")
						return nil
					})
					if val, err := get.Result(); err != nil || val != "ok" {
						t.Fatalf("Get() = %q, %v; want %q, nil", val, err, "ok")
					}
				default:
					if val, err := client.Get(ctx, "key").Result(); err != nil || val != "ok" {
						t.Fatalf("Get() = %q, %v; want %q, nil", val, err, "ok")
					}
				}
				if n := targetGets.Load(); n != 1 {
					t.Fatalf("target served %d commands, want 1", n)
				}
			})
		}
	}
}

// newRedirectTestServer starts a RESP server on 127.0.0.2 and returns its
// address. reply receives the lowercased command arguments.
func newRedirectTestServer(t *testing.T, reply func(args []string) string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func() { defer wg.Done(); serveRedirectTestConn(conn, reply) }()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().String()
}

func serveRedirectTestConn(conn net.Conn, reply func(args []string) string) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		n, err := strconv.Atoi(strings.TrimPrefix(scanner.Text(), "*"))
		if err != nil || n <= 0 {
			return
		}
		args := make([]string, 0, n+1)
		for i := 0; i < n; i++ {
			if !scanner.Scan() || !scanner.Scan() {
				return
			}
			args = append(args, strings.ToLower(scanner.Text()))
		}
		args = append(args, "") // so reply can index args[1]
		if _, err := conn.Write([]byte(reply(args))); err != nil {
			return
		}
	}
}

type wrapAskRetryHook struct {
	clusterMetadataNodeHook
	calls int
}

func (h *wrapAskRetryHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return func(ctx context.Context, cmds []Cmder) error {
		h.calls++
		if len(cmds) != 2 || cmds[0].Name() != "asking" {
			return fmt.Errorf("unexpected ASK pipeline: %v", cmds)
		}
		if _, ok := cmds[0].(*Cmd); !ok {
			return fmt.Errorf("unexpected ASKING type %T", cmds[0])
		}
		err := next(ctx, cmds)
		if _, ok := IsMovedError(err); !ok || servingEndpointFromErr(err) != "" {
			return fmt.Errorf("expected plain MOVED in hook, got %T: %v", err, err)
		}
		err = fmt.Errorf("hook: %w", err)
		cmds[1].SetErr(err)
		return err
	}
}

func TestClusterAskRetryEndpoint(t *testing.T) {
	const (
		source   = "source.example:7000"
		importer = "old.example:7001"
		handoff  = "new.example:7001"
		moved    = "MOVED 0 :7002"
	)
	for _, tt := range []struct {
		name, endpoint, redirect, wantAddr      string
		slotChild, wrap, retry, reject, exhaust bool
	}{
		{name: "moved", endpoint: handoff, redirect: moved, wantAddr: "new.example:7002"},
		{name: "ask", endpoint: handoff, redirect: "ASK 0 :7002", wantAddr: "new.example:7002"},
		{name: "slot child", slotChild: true, endpoint: handoff, redirect: moved, wantAddr: "new.example:7002"},
		{name: "slot child ask", slotChild: true, endpoint: handoff, redirect: "ASK 0 :7002", wantAddr: "new.example:7002"},
		{name: "hook", wrap: true, endpoint: handoff, redirect: moved, wantAddr: "new.example:7002"},
		{name: "no handoff", redirect: moved, wantAddr: "old.example:7002"},
		{name: "absolute", endpoint: handoff, redirect: "MOVED 0 other.example:7002", wantAddr: "other.example:7002"},
		{name: "replacement connection", retry: true, endpoint: handoff, redirect: moved, wantAddr: "old.example:7002"},
		{name: "asking rejected", reject: true, endpoint: handoff, redirect: moved},
		{name: "redirect limit", exhaust: true, endpoint: handoff, redirect: moved},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var trace []string
			record := func(s string) {
				mu.Lock()
				defer mu.Unlock()
				trace = append(trace, s)
			}
			var asks atomic.Int32
			server := func(role string) string {
				return "127.0.0.1" + newClusterCSCTestServer(t, func(cmd string) string {
					switch cmd {
					case "hello":
						return "%0\r\n"
					case "asking":
						record(role + "." + cmd)
						if tt.reject {
							return "-NOPERM denied\r\n"
						}
						// READONLY forces the node pipeline to retry on a new socket.
						if tt.retry && asks.Add(1) == 1 {
							return "-READONLY retry\r\n"
						}
					case "get":
						record(role + "." + cmd)
						switch role {
						case "source":
							return "-ASK 0 " + importer + "\r\n"
						case "importer":
							return "-" + tt.redirect + "\r\n"
						default:
							return "$2\r\nok\r\n"
						}
					}
					return "+OK\r\n"
				})
			}
			from, via, to := server("source"), server("importer"), server("target")
			opt := &ClusterOptions{
				PoolSize: 1, PipelinePoolSize: 1, DisableIdentity: true, MaxRedirects: 2,
				MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
					return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: source}}}}, nil
				},
				Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
					var d net.Dialer
					switch addr {
					case source:
						addr = from
					case importer:
						addr = via
					default:
						record(addr)
						addr = to
					}
					return d.DialContext(ctx, network, addr)
				},
			}
			if tt.slotChild {
				opt.PipelinePoolSize = -1
			}
			if tt.retry {
				opt.MaxRetries = 1
			}
			if tt.exhaust {
				opt.MaxRedirects = 1
			}
			c := NewClusterClient(opt)
			defer c.Close()
			ctx := context.Background()
			node, err := c.nodes.GetOrCreate(importer)
			if err != nil {
				t.Fatal(err)
			}
			// Model a completed handoff on the connection the ASK batch will use.
			err = node.Client.withPipelineConn(ctx, func(_ context.Context, cn *pool.Conn) error {
				cn.SetServingEndpoint(tt.endpoint)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			var hook wrapAskRetryHook
			if tt.wrap {
				node.Client.AddHook(&hook)
			}
			cmd := NewStringCmd(ctx, "get", "key")
			if tt.slotChild {
				decision := c.commandRoutingDecision(ctx, cmd)
				err = c.executeMultiSlotCommand(ctx, cmd, decision.naturalSlot, &decision)
			} else {
				err = c.Process(ctx, cmd)
			}
			if tt.wrap && hook.calls != 1 {
				t.Fatalf("pipeline hook ran %d times, want 1", hook.calls)
			}
			switch {
			case tt.reject:
				if err == nil || err.Error() != "NOPERM denied" || cmd.Err() != err {
					t.Fatalf("expected ASKING error, got %v, cmd.Err() = %v", err, cmd.Err())
				}
			case tt.exhaust:
				if _, ok := IsMovedError(err); !ok || servingEndpointFromErr(err) != "" || cmd.Err() != err {
					t.Fatalf("expected plain MOVED, got %T: %v, cmd.Err() = %v", err, err, cmd.Err())
				}
			default:
				if err != nil || cmd.Err() != nil || cmd.Val() != "ok" {
					t.Fatalf("GET = %q, %v, cmd.Err() = %v", cmd.Val(), err, cmd.Err())
				}
			}
			want := "source.get importer.asking importer.get"
			if tt.retry {
				want += " importer.asking importer.get"
			}
			if tt.wantAddr != "" {
				want += " " + tt.wantAddr
				if strings.HasPrefix(tt.redirect, "ASK ") {
					want += " target.asking"
				}
				want += " target.get"
			}
			mu.Lock()
			defer mu.Unlock()
			if got := strings.Join(trace, " "); got != want {
				t.Fatalf("route = %q, want %q", got, want)
			}
		})
	}
}

func TestRedirectAddr(t *testing.T) {
	opt := &ClusterOptions{}
	opt.init()
	nodes := newClusterNodes(opt)
	defer nodes.Close()

	node, err := nodes.GetOrCreate("10.0.0.5:6379")
	if err != nil {
		t.Fatal(err)
	}
	ipv6, err := nodes.GetOrCreate("[2001:db8::1]:6379")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		addr string
		node *clusterNode
		want string
	}{
		{":6380", node, "10.0.0.5:6380"},
		{":6380", ipv6, "[2001:db8::1]:6380"},
		{"10.0.0.6:6380", node, "10.0.0.6:6380"},
		{":6380", nil, ":6380"},
	}
	for _, tc := range tests {
		if got := redirectAddr(tc.addr, tc.node, ""); got != tc.want {
			t.Errorf("redirectAddr(%q) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

func TestIsMovedSameConnAddr(t *testing.T) {
	tests := []struct {
		moved string
		addr  string
		want  bool
	}{
		{"MOVED 1 10.0.0.5:6380", "10.0.0.5:6380", true},
		{"MOVED 1 10.0.0.6:6380", "10.0.0.5:6380", false},
		// check different casing
		{"MOVED 1 Redis:6379", "redis:6379", true},
		// a new node that contains previous connection name
		{"MOVED 1 new-redis:6379", "redis:6379", false},
		// check unbracketed IPv6 address.
		{"MOVED 1 ::1:6379", "[::1]:6379", true},
		{"MOVED 1 ::2:6379", "[::1]:6379", false},
		{"MOVED 1 [::1]:6379", "::1:6379", true},
		// Without a host the redirect is relative to the sending connection.
		{"MOVED 1 :6380", "10.0.0.5:6380", true},
		{"MOVED 1 :6381", "10.0.0.5:6380", false},
		{"ASK 1 :6380", "10.0.0.5:6380", false},
	}
	for _, tc := range tests {
		err := proto.ParseErrorReply([]byte("-" + tc.moved))
		if got := isMovedSameConnAddr(err, tc.addr); got != tc.want {
			t.Errorf("isMovedSameConnAddr(%q, %q) = %v, want %v", tc.moved, tc.addr, got, tc.want)
		}
	}
}

// After a maintenance-notification handoff, Options.Addr stays at the old
// endpoint while the pooled connection serves from a new one. Hostless
// redirects must reuse the serving host, not the configured address (#4230).
func TestRedirectAddrPreferServingEndpoint(t *testing.T) {
	opt := &ClusterOptions{}
	opt.init()
	nodes := newClusterNodes(opt)
	defer nodes.Close()

	node, err := nodes.GetOrCreate("10.0.0.5:6379")
	if err != nil {
		t.Fatal(err)
	}

	if got := redirectAddr(":6380", node, "10.0.0.9:7000"); got != "10.0.0.9:6380" {
		t.Errorf("redirectAddr(%q) = %q, want %q", ":6380", got, "10.0.0.9:6380")
	}
	// Empty serving endpoint falls back to the node's configured address.
	if got := redirectAddr(":6380", node, ""); got != "10.0.0.5:6380" {
		t.Errorf("fallback redirectAddr = %q, want configured host", got)
	}
	// Absolute redirects are unchanged.
	if got := redirectAddr("10.0.0.6:6380", node, "10.0.0.9:7000"); got != "10.0.0.6:6380" {
		t.Errorf("redirectAddr absolute = %q, want %q", got, "10.0.0.6:6380")
	}
}

func TestConnServingEndpoint(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
	cn := pool.NewConn(c1)
	if got := cn.ServingEndpoint(); got != "" {
		t.Fatalf("ServingEndpoint() = %q, want empty", got)
	}
	cn.SetServingEndpoint("localhost:16600")
	if got := cn.ServingEndpoint(); got != "localhost:16600" {
		t.Fatalf("ServingEndpoint() = %q, want localhost:16600", got)
	}
	// Empty set is ignored.
	cn.SetServingEndpoint("")
	if got := cn.ServingEndpoint(); got != "localhost:16600" {
		t.Fatalf("empty SetServingEndpoint cleared value: %q", got)
	}
}

// Pipeline and TxPipeline resolve hostless MOVED/ASK while the connection is
// still held. The per-connection serving endpoint must drive redirectAddr
// without a client-wide last-writer slot (#4233 review).
func TestRedirectAddrUsesHeldConnEndpoint(t *testing.T) {
	opt := &ClusterOptions{}
	opt.init()
	nodes := newClusterNodes(opt)
	defer nodes.Close()

	node, err := nodes.GetOrCreate("10.0.0.5:6379")
	if err != nil {
		t.Fatal(err)
	}
	if got := redirectAddr(":6380", node, ""); got != "10.0.0.5:6380" {
		t.Fatalf("before endpoint: redirectAddr = %q, want configured host", got)
	}
	if got := redirectAddr(":6380", node, "10.0.0.9:7000"); got != "10.0.0.9:6380" {
		t.Fatalf("with held conn endpoint: redirectAddr = %q, want serving host", got)
	}
}

// EXEC-stage MOVED/ASK must carry the held connection endpoint the same way
// queue-stage redirects do (Bugbot on #4233).
func TestClassifyExecErrorCarriesServingEndpoint(t *testing.T) {
	opt := &ClusterOptions{}
	opt.init()
	c := &ClusterClient{opt: opt}

	moved := proto.ParseErrorReply([]byte("-MOVED 1 :6380"))
	ask := proto.ParseErrorReply([]byte("-ASK 1 :6380"))
	serving := "10.0.0.9:7000"

	movedOut := c.classifyExecError(moved, nil, nil, serving)
	if movedOut.kind != txRetryMoved || movedOut.endpoint != serving || movedOut.addr != ":6380" {
		t.Fatalf("MOVED EXEC: kind=%v addr=%q endpoint=%q", movedOut.kind, movedOut.addr, movedOut.endpoint)
	}
	askOut := c.classifyExecError(ask, nil, nil, serving)
	if askOut.kind != txRetryAsk || askOut.endpoint != serving || askOut.addr != ":6380" {
		t.Fatalf("ASK EXEC: kind=%v addr=%q endpoint=%q", askOut.kind, askOut.addr, askOut.endpoint)
	}

	nodes := newClusterNodes(opt)
	defer nodes.Close()
	node, err := nodes.GetOrCreate("10.0.0.5:6379")
	if err != nil {
		t.Fatal(err)
	}
	if got := redirectAddr(movedOut.addr, node, movedOut.endpoint); got != "10.0.0.9:6380" {
		t.Fatalf("EXEC MOVED redirectAddr = %q, want serving host", got)
	}
}

// wrapServingEndpoint attaches the held connection endpoint so pipeline /
// ASK-retry Exec errors stay usable after maintenance handoff (#4233 Bugbot).
func TestWrapServingEndpointOnHostlessRedirect(t *testing.T) {
	cn := pool.NewConn(nil)
	cn.SetServingEndpoint("10.0.0.9:7000")
	moved := proto.ParseErrorReply([]byte("-MOVED 1 :6380"))
	wrapped := wrapServingEndpoint(cn, moved)
	if got := servingEndpointFromErr(wrapped); got != "10.0.0.9:7000" {
		t.Fatalf("servingEndpointFromErr = %q, want 10.0.0.9:7000", got)
	}
	movedOK, askOK, addr := isMovedError(wrapped)
	if !movedOK || askOK || addr != ":6380" {
		t.Fatalf("isMovedError = moved=%v ask=%v addr=%q", movedOK, askOK, addr)
	}
	ask := proto.ParseErrorReply([]byte("-ASK 1 :6380"))
	askWrapped := wrapServingEndpoint(cn, ask)
	if got := servingEndpointFromErr(askWrapped); got != "10.0.0.9:7000" {
		t.Fatalf("ASK servingEndpointFromErr = %q", got)
	}
}

// executeMultiSlotCommand must walk wrappers via servingEndpointFromErr, not a
// top-level type assert, so a hook-wrapped MOVED still carries the handoff host.
func TestServingEndpointFromErrWalksUnwrap(t *testing.T) {
	inner := &errWithServingEndpoint{
		endpoint: "10.0.0.9:7000",
		err:      proto.ParseErrorReply([]byte("-MOVED 1 :6380")),
	}
	// stdlib errors.As only walks Unwrap; emulate a process hook.
	var chained error = inner
	if got := servingEndpointFromErr(chained); got != "10.0.0.9:7000" {
		t.Fatalf("direct = %q", got)
	}
	chained = fmt.Errorf("hook: %w", inner)
	if got := servingEndpointFromErr(chained); got != "10.0.0.9:7000" {
		t.Fatalf("fmt-wrapped = %q", got)
	}
}

// servingEndpointHook short-circuits every command with a wrapped redirect,
// as the process path returns it after a handoff.
type servingEndpointHook struct{ err error }

func (h servingEndpointHook) DialHook(next DialHook) DialHook { return next }

func (h servingEndpointHook) ProcessHook(ProcessHook) ProcessHook {
	return func(context.Context, Cmder) error { return h.err }
}

func (h servingEndpointHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// TestWatchKeepsServingEndpoint: Client.Watch returns the WATCH error with its
// serving endpoint, so ClusterClient.Watch can resolve a hostless redirect.
func TestWatchKeepsServingEndpoint(t *testing.T) {
	ctx := context.Background()
	moved := proto.ParseErrorReply([]byte("-MOVED 1 :6380"))
	c := NewClient(&Options{Addr: "127.0.0.1:1"})
	defer c.Close()
	c.AddHook(servingEndpointHook{err: &errWithServingEndpoint{endpoint: "10.0.0.9:7000", err: moved}})
	err := c.Watch(ctx, func(*Tx) error { return nil }, "k")
	if got := servingEndpointFromErr(err); got != "10.0.0.9:7000" {
		t.Fatalf("Watch err = %v, serving endpoint %q, want 10.0.0.9:7000", err, got)
	}
}

// TestProcessStripsServingEndpointWrapper: Client, Tx and Conn keep the
// serving-endpoint wrapper off cmd.Err().
func TestProcessStripsServingEndpointWrapper(t *testing.T) {
	ctx := context.Background()
	moved := proto.ParseErrorReply([]byte("-MOVED 1 :6380"))
	hook := servingEndpointHook{err: &errWithServingEndpoint{endpoint: "10.0.0.9:7000", err: moved}}
	c := NewClient(&Options{Addr: "127.0.0.1:1"})
	defer c.Close()
	c.AddHook(hook)
	conn := c.Conn()
	defer conn.Close()
	tx := c.newTx()
	defer tx.Close(ctx)
	for name, process := range map[string]func(context.Context, Cmder) error{
		"Client": c.Process,
		"Conn":   conn.Process,
		"Tx":     tx.Process,
	} {
		cmd := NewStatusCmd(ctx, "get", "k")
		_ = process(ctx, cmd)
		if _, ok := cmd.Err().(*errWithServingEndpoint); ok {
			t.Fatalf("%s: cmd.Err() is the serving-endpoint wrapper, want the MOVED error", name)
		}
		if cmd.Err() != moved {
			t.Fatalf("%s: cmd.Err() = %v, want %v", name, cmd.Err(), moved)
		}
	}
}
