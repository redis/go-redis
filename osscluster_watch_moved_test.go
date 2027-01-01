package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/maintnotifications"
)

const (
	watchRedirectKey = "watch-redirect"
	// watchRedirectGarbage is sent as is and breaks the reply stream.
	watchRedirectGarbage = "@garbage"
)

// watchRedirectNode is a fake cluster node with just enough MULTI/EXEC to drive
// ClusterClient.Watch.
type watchRedirectNode struct {
	addr string

	mu      sync.Mutex
	multi   bool
	aborted bool
	// failExec makes EXEC answer as if a watched key changed.
	failExec bool
	queued   []string
	applied  []string // writes that ran, in order
	watched  []string // first key of each WATCH, in order

	// redirect returns an error reply for a command, or "" to run it.
	redirect func(cmd string, queued bool) string
	slots    func() string
}

func newWatchRedirectNode(t *testing.T) *watchRedirectNode {
	n := &watchRedirectNode{}
	n.addr = newRedirectTestServer(t, n.reply)
	return n
}

func (n *watchRedirectNode) reply(args []string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	cmd := args[0]
	switch cmd {
	case "hello":
		return "%0\r\n"
	case "client", "unwatch":
		return "+OK\r\n"
	case "cluster":
		if args[1] == "slots" {
			return n.slots()
		}
		return "-ERR unknown subcommand\r\n"
	case "multi":
		n.multi, n.aborted, n.queued = true, false, nil
		return "+OK\r\n"
	case "discard":
		n.multi, n.queued = false, nil
		return "+OK\r\n"
	}
	if n.redirect != nil {
		if reply := n.redirect(cmd, n.multi); reply != "" {
			if n.multi && cmd != "exec" {
				n.aborted = true
			} else {
				n.multi = false
			}
			if reply == watchRedirectGarbage {
				return reply + "\r\n"
			}
			return "-" + reply + "\r\n"
		}
	}
	switch {
	case cmd == "watch":
		n.watched = append(n.watched, args[1])
		return "+OK\r\n"
	case cmd == "exec":
		n.multi = false
		if n.aborted {
			return "-EXECABORT Transaction discarded because of previous errors.\r\n"
		}
		if n.failExec {
			return "*-1\r\n"
		}
		reply := fmt.Sprintf("*%d\r\n", len(n.queued))
		for _, c := range n.queued {
			reply += n.run(c)
		}
		return reply
	case n.multi:
		n.queued = append(n.queued, cmd)
		return "+QUEUED\r\n"
	default:
		return n.run(cmd)
	}
}

func (n *watchRedirectNode) run(cmd string) string {
	switch cmd {
	case "get":
		return "$1\r\n1\r\n"
	case "mget":
		return "*2\r\n$1\r\n1\r\n$1\r\n1\r\n"
	case "strlen":
		return ":1\r\n"
	case "set", "incr":
		n.applied = append(n.applied, cmd)
		return ":1\r\n"
	}
	return "+OK\r\n"
}

func (n *watchRedirectNode) writes() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.applied)
}

func newWatchRedirectCluster(t *testing.T, configure ...func(*ClusterOptions)) (client *ClusterClient, source, target *watchRedirectNode) {
	t.Helper()
	if ln, err := net.Listen("tcp", "127.0.0.2:0"); err != nil {
		t.Skipf("127.0.0.2 is not available: %v", err)
	} else {
		_ = ln.Close()
	}
	source, target = newWatchRedirectNode(t), newWatchRedirectNode(t)
	slots := func() string {
		host, port, _ := net.SplitHostPort(source.addr)
		return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$%d\r\n%s\r\n:%s\r\n", len(host), host, port)
	}
	source.slots, target.slots = slots, slots
	opt := &ClusterOptions{
		Addrs:                    []string{source.addr},
		DisableIdentity:          true,
		MinRetryBackoff:          -1,
		MaxRetryBackoff:          -1,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
	for _, f := range configure {
		f(opt)
	}
	client = NewClusterClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	return client, source, target
}

// The slot moves to another node after WATCH succeeded, so a command of the
// callback is redirected. Watch must run the callback again on the new node.
func TestClusterWatchFollowsCallbackRedirect(t *testing.T) {
	ctx := context.Background()
	slot := clusterKeySlot(watchRedirectKey)
	getSet := func(tx *Tx) error {
		if err := tx.Get(ctx, watchRedirectKey).Err(); err != nil {
			return err
		}
		_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
			pipe.Get(ctx, watchRedirectKey)
			pipe.Set(ctx, watchRedirectKey, 2, 0)
			return nil
		})
		return err
	}
	directGet := func(cmd string, queued bool) bool { return cmd == "get" && !queued }
	for _, tc := range []struct {
		name  string
		moved func(cmd string, queued bool) bool
		fn    func(tx *Tx) error
	}{
		{"command", directGet, getSet},
		{"queued", func(cmd string, queued bool) bool { return cmd == "set" && queued }, getSet},
		{"exec", func(cmd string, _ bool) bool { return cmd == "exec" }, getSet},
		{"pipeline", directGet, func(tx *Tx) error {
			if _, err := tx.Pipelined(ctx, func(pipe Pipeliner) error {
				pipe.Get(ctx, watchRedirectKey)
				return nil
			}); err != nil {
				return err
			}
			return getSet(tx)
		}},
		{"wrapped", directGet, func(tx *Tx) error {
			if err := getSet(tx); err != nil {
				return fmt.Errorf("update failed: %w", err)
			}
			return nil
		}},
		{"error of the first redirected command", directGet, func(tx *Tx) error {
			first := tx.Get(ctx, watchRedirectKey)
			_ = tx.Get(ctx, watchRedirectKey)
			if err := first.Err(); err != nil {
				return err
			}
			return getSet(tx)
		}},
		{"error of the second pipelined command", directGet, func(tx *Tx) error {
			cmds, _ := tx.Pipelined(ctx, func(pipe Pipeliner) error {
				pipe.Get(ctx, watchRedirectKey)
				pipe.Get(ctx, watchRedirectKey)
				return nil
			})
			if err := cmds[1].Err(); err != nil {
				return err
			}
			return getSet(tx)
		}},
		{"error of the queued command", func(cmd string, queued bool) bool { return queued && cmd != "exec" }, func(tx *Tx) error {
			cmds, _ := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
				pipe.Get(ctx, watchRedirectKey)
				pipe.Set(ctx, watchRedirectKey, 2, 0)
				return nil
			})
			return cmds[1].Err()
		}},
		{"queued TRYAGAIN next to the redirect", func(cmd string, queued bool) bool { return cmd == "set" && queued }, func(tx *Tx) error {
			_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
				pipe.MGet(ctx, watchRedirectKey, watchRedirectKey)
				pipe.Set(ctx, watchRedirectKey, 2, 0)
				return nil
			})
			return err
		}},
		{"time argument", func(cmd string, queued bool) bool { return cmd == "set" && queued }, func(tx *Tx) error {
			_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
				pipe.Set(ctx, watchRedirectKey, time.Now(), 0)
				return nil
			})
			return err
		}},
		{"watch and unwatch in the callback", directGet, func(tx *Tx) error {
			if err := tx.Unwatch(ctx).Err(); err != nil {
				return err
			}
			if err := tx.Watch(ctx, watchRedirectKey).Err(); err != nil {
				return err
			}
			return getSet(tx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, source, target := newWatchRedirectCluster(t)
			source.redirect = func(cmd string, queued bool) string {
				if tc.moved(cmd, queued) {
					return fmt.Sprintf("MOVED %d %s", slot, target.addr)
				}
				if cmd == "mget" {
					return "TRYAGAIN Multiple keys request during rehashing of slot"
				}
				return ""
			}
			calls := 0
			err := client.Watch(ctx, func(tx *Tx) error {
				calls++
				return tc.fn(tx)
			}, watchRedirectKey)
			if err != nil || calls != 2 {
				t.Fatalf("Watch() = %v after %d callback runs; want nil after 2", err, calls)
			}
			if s, d := source.writes(), target.writes(); s != 0 || d != 1 {
				t.Fatalf("writes: source %d, target %d; want 0, 1", s, d)
			}
		})
	}
}

// A MOVED without a host is relative to the endpoint that the connection serves
// from, also when EXEC or a queued command is redirected.
func TestClusterWatchCallbackRedirectServingEndpoint(t *testing.T) {
	ctx := context.Background()
	for _, moved := range []string{"get", "set", "exec"} {
		t.Run(moved, func(t *testing.T) {
			const oldHost = "127.0.0.9"
			client, source, target := newWatchRedirectCluster(t, func(opt *ClusterOptions) {
				seed := opt.Addrs[0]
				opt.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
					if host, port, _ := net.SplitHostPort(addr); host == oldHost {
						if _, p, _ := net.SplitHostPort(seed); p != port {
							return nil, fmt.Errorf("unexpected dial of %s", addr)
						}
						addr = seed
					}
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
			})
			_, sourcePort, _ := net.SplitHostPort(source.addr)
			_, targetPort, _ := net.SplitHostPort(target.addr)
			source.slots = func() string {
				return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$%d\r\n%s\r\n:%s\r\n", len(oldHost), oldHost, sourcePort)
			}
			source.redirect = func(cmd string, _ bool) string {
				if cmd == moved {
					return fmt.Sprintf("MOVED %d :%s", clusterKeySlot(watchRedirectKey), targetPort)
				}
				return ""
			}
			calls := 0
			err := client.Watch(ctx, func(tx *Tx) error {
				calls++
				cn, err := tx.connPool.Get(ctx)
				if err != nil {
					return err
				}
				if calls == 1 {
					cn.SetServingEndpoint(source.addr)
				}
				tx.connPool.Put(ctx, cn)
				if err := tx.Get(ctx, watchRedirectKey).Err(); err != nil {
					return err
				}
				_, err = tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Set(ctx, watchRedirectKey, 2, 0)
					return nil
				})
				return err
			}, watchRedirectKey)
			if err != nil || calls != 2 || target.writes() != 1 {
				t.Fatalf("Watch() = %v after %d callback runs, target writes %d; want nil, 2, 1", err, calls, target.writes())
			}
		})
	}
}

// A pipeline is resent as a whole when its first command fails with a retryable
// error, so its writes can run before an attempt that is redirected.
func TestClusterWatchCallbackRedirectAfterPipelineRetry(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t, func(opt *ClusterOptions) { opt.MaxRetries = 3 })
	gets := 0
	source.redirect = func(cmd string, _ bool) string {
		switch {
		case cmd == "get" && gets == 0:
			gets++
			return "TRYAGAIN Multiple keys request during rehashing of slot"
		case (cmd == "get" || cmd == "incr") && len(source.applied) > 0:
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	calls := 0
	err := client.Watch(ctx, func(tx *Tx) error {
		calls++
		_, err := tx.Pipelined(ctx, func(pipe Pipeliner) error {
			pipe.Get(ctx, watchRedirectKey)
			pipe.Incr(ctx, watchRedirectKey)
			return nil
		})
		return err
	}, watchRedirectKey)
	if !isMovedReply(err) || calls != 1 {
		t.Fatalf("Watch() = %v after %d callback runs; want MOVED after 1", err, calls)
	}
	if s, d := source.writes(), target.writes(); s != 1 || d != 0 {
		t.Fatalf("writes: source %d, target %d; want 1, 0", s, d)
	}
}

// A hook can run a transaction again. EXEC must not be taken as aborted because
// of the first run.
func TestClusterWatchCallbackRedirectHookRetry(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t)
	redirected := false
	source.redirect = func(cmd string, queued bool) string {
		if cmd == "incr" && queued && !redirected {
			redirected = true
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	client.OnNewNode(func(node *Client) { node.AddHook(watchRetryHook{}) })
	calls := 0
	_ = client.Watch(ctx, func(tx *Tx) error {
		calls++
		_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
			pipe.Incr(ctx, watchRedirectKey)
			return nil
		})
		return err
	}, watchRedirectKey)
	if s, d := source.writes(), target.writes(); calls != 1 || s != 1 || d != 0 {
		t.Fatalf("callback runs %d, writes: source %d, target %d; want 1, 1, 0", calls, s, d)
	}
}

type watchRetryHook struct{}

func (watchRetryHook) DialHook(next DialHook) DialHook          { return next }
func (watchRetryHook) ProcessHook(next ProcessHook) ProcessHook { return next }
func (watchRetryHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return func(ctx context.Context, cmds []Cmder) error {
		err := next(ctx, cmds)
		if IsExecAbortError(err) {
			_ = next(ctx, cmds)
		}
		return err
	}
}

// Commands of one Tx are serialized by its connection, so recording them must
// not add a data race. Run with -race.
func TestClusterWatchCallbackConcurrentCommands(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t)
	source.redirect = func(cmd string, _ bool) string {
		if cmd == "get" {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	err := client.Watch(ctx, func(tx *Tx) error {
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = tx.Get(ctx, watchRedirectKey).Err()
				_ = tx.Incr(ctx, watchRedirectKey).Err()
			}()
		}
		wg.Wait()
		return nil
	}, watchRedirectKey)
	if err != nil {
		t.Fatal(err)
	}
	if s, d := source.writes(), target.writes(); s != 8 || d != 0 {
		t.Fatalf("writes: source %d, target %d; want 8, 0", s, d)
	}
}

// Watch must return the callback error, without a second run, when the redirect
// is not the reason for it or when a second run could repeat a write.
func TestClusterWatchReturnsCallbackError(t *testing.T) {
	ctx := context.Background()
	slot := clusterKeySlot(watchRedirectKey)
	errUser := errors.New("user error")
	incr := func(tx *Tx) error {
		_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
			pipe.Incr(ctx, watchRedirectKey)
			return nil
		})
		return err
	}
	get := func(tx *Tx) error { return tx.Get(ctx, watchRedirectKey).Err() }
	strlenMoved := func(cmd, moved string) string { return map[string]string{"strlen": moved}[cmd] }
	// strlenThenPanic returns the MOVED of STRLEN after send, which must panic.
	strlenThenPanic := func(tx *Tx, send func()) (err error) {
		moved := tx.StrLen(ctx, watchRedirectKey).Err()
		defer func() {
			if err = moved; recover() == nil {
				err = errors.New("the reply reader did not panic")
			}
		}()
		send()
		return nil
	}

	for _, tc := range []struct {
		name  string
		slot  int
		reply func(cmd, moved string) string
		fn    func(tx *Tx, moved string) error
		is    func(err error) bool
		write int
	}{
		{
			name:  "redirect replaced by a user error",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn:    func(tx *Tx, _ string) error { _ = get(tx); return errUser },
			is:    func(err error) bool { return err == errUser },
		},
		{
			name:  "redirect of another client",
			reply: func(string, string) string { return "" },
			fn:    func(_ *Tx, moved string) error { return proto.ParseErrorReply([]byte("-" + moved)) },
			is:    isMovedReply,
		},
		{
			name:  "redirect of another client after an own one",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, moved string) error {
				_ = get(tx)
				return proto.ParseErrorReply([]byte("-" + moved))
			},
			is: isMovedReply,
		},
		{
			name:  "key outside the watched slot",
			slot:  slot + 1,
			reply: func(cmd, moved string) string { return map[string]string{"incr": moved}[cmd] },
			fn:    func(tx *Tx, _ string) error { return incr(tx) },
			is:    IsExecAbortError,
		},
		{
			name:  "ASK",
			reply: func(cmd, moved string) string { return map[string]string{"get": "ASK" + moved[len("MOVED"):]}[cmd] },
			fn:    func(tx *Tx, _ string) error { return get(tx) },
			is:    func(err error) bool { return isAskReply(err) },
		},
		{
			name:  "redirect joined with a user error",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn:    func(tx *Tx, _ string) error { return errors.Join(errUser, get(tx)) },
			is:    func(err error) bool { return errors.Is(err, errUser) },
		},
		{
			name:  "command that must not be repeated",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := tx.DoRawWriteTo(ctx, io.Discard, "strlen", watchRedirectKey).Err(); err != nil {
					return err
				}
				return get(tx)
			},
			is: isMovedReply,
		},
		{
			name:  "unknown command before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := tx.Do(ctx, "mymodule.write", watchRedirectKey).Err(); err != nil {
					return err
				}
				return get(tx)
			},
			is: isMovedReply,
		},
		{
			name:  "write before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := tx.Incr(ctx, watchRedirectKey).Err(); err != nil {
					return err
				}
				return get(tx)
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "pipelined write before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				_, err := tx.Pipelined(ctx, func(pipe Pipeliner) error {
					pipe.Incr(ctx, watchRedirectKey)
					pipe.Get(ctx, watchRedirectKey)
					return nil
				})
				return err
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "transaction before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := incr(tx); err != nil {
					return err
				}
				return get(tx)
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			// A script can write and then return this error itself, so MOVED does
			// not prove that a write outside MULTI/EXEC did not run.
			name:  "redirected write outside a transaction",
			reply: func(cmd, moved string) string { return map[string]string{"incr": moved}[cmd] },
			fn:    func(tx *Tx, _ string) error { return tx.Incr(ctx, watchRedirectKey).Err() },
			is:    isMovedReply,
		},
		{
			name:  "MOVED from the writer of a raw reply",
			reply: func(string, string) string { return "" },
			fn: func(tx *Tx, moved string) error {
				w := watchErrWriter{proto.ParseErrorReply([]byte("-" + moved))}
				return tx.DoRawWriteTo(ctx, w, "get", watchRedirectKey).Err()
			},
			is: isMovedReply,
		},
		{
			name:  "write displayed as WATCH before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := tx.Do(ctx, cscWireSmuggler{wire: "incr", str: "watch"}, watchRedirectKey).Err(); err != nil {
					return err
				}
				return get(tx)
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "write named GET before the redirect",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				if err := tx.Process(ctx, watchNamedCmd{NewCmd(ctx, "incr", watchRedirectKey), "get"}); err != nil {
					return err
				}
				return get(tx)
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "write renamed to GET while it is sent",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				args := []interface{}{"incr", nil}
				args[1] = watchRenameArg{args, "get"}
				if err := tx.Do(ctx, args...).Err(); err != nil {
					return err
				}
				return get(tx)
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "next command changed to a write while it is sent",
			reply: func(cmd, moved string) string { return map[string]string{"strlen": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				next := []interface{}{"get", watchRedirectKey}
				cmds, _ := tx.Pipelined(ctx, func(pipe Pipeliner) error {
					pipe.Do(ctx, "get", watchRenameArg{next, "incr"})
					pipe.Do(ctx, next...)
					pipe.StrLen(ctx, watchRedirectKey)
					return nil
				})
				return cmds[2].Err()
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "next queued command changed to DISCARD while it is sent",
			reply: func(cmd, moved string) string { return map[string]string{"strlen": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				next := []interface{}{"get"}
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Do(ctx, "get", watchRenameArg{next, "discard"})
					pipe.Do(ctx, next...)
					pipe.Incr(ctx, watchRedirectKey)
					pipe.Do(ctx, "multi")
					pipe.StrLen(ctx, watchRedirectKey)
					return nil
				})
				return err
			},
			is:    func(err error) bool { return isMovedReply(err) || IsExecAbortError(err) },
			write: 1,
		},
		{
			name:  "argument error that is the MOVED of another client",
			reply: func(string, string) string { return "" },
			fn: func(tx *Tx, moved string) error {
				return tx.Do(ctx, "get", watchErrArg{proto.ParseErrorReply([]byte("-" + moved))}).Err()
			},
			is: isMovedReply,
		},
		{
			name:  "queued argument error that is the MOVED of another client",
			reply: func(string, string) string { return "" },
			fn: func(tx *Tx, moved string) error {
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Set(ctx, watchRedirectKey, watchErrArg{proto.ParseErrorReply([]byte("-" + moved))}, 0)
					return nil
				})
				return err
			},
			is: isMovedReply,
		},
		{
			name:  "write after DISCARD in a transaction",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved}[cmd] },
			fn: func(tx *Tx, _ string) error {
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Do(ctx, "discard")
					pipe.Incr(ctx, watchRedirectKey)
					pipe.Do(ctx, "multi")
					pipe.Get(ctx, watchRedirectKey)
					return nil
				})
				return err
			},
			is:    func(err error) bool { return isMovedReply(err) || IsExecAbortError(err) },
			write: 1,
		},
		{
			name: "MOVED without an address",
			reply: func(cmd, moved string) string {
				return map[string]string{"get": moved[:strings.LastIndex(moved, " ")]}[cmd]
			},
			fn: func(tx *Tx, _ string) error { return get(tx) },
			is: isMovedReply,
		},
		{
			name: "MOVED without a port",
			reply: func(cmd, moved string) string {
				return map[string]string{"get": moved[:strings.LastIndex(moved, ":")]}[cmd]
			},
			fn: func(tx *Tx, _ string) error { return get(tx) },
			is: isMovedReply,
		},
		{
			name: "MOVED with an empty port",
			reply: func(cmd, moved string) string {
				return map[string]string{"get": moved[:strings.LastIndex(moved, ":")+1]}[cmd]
			},
			fn: func(tx *Tx, _ string) error { return get(tx) },
			is: isMovedReply,
		},
		{
			name:  "command whose reply reader panics after the redirect",
			reply: strlenMoved,
			fn: func(tx *Tx, _ string) error {
				return strlenThenPanic(tx, func() {
					_ = tx.Process(ctx, NewRawWriteToCmd(ctx, watchPanicWriter{}, "incr", watchRedirectKey))
				})
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "pipeline whose reply reader panics after the redirect",
			reply: strlenMoved,
			fn: func(tx *Tx, _ string) error {
				return strlenThenPanic(tx, func() {
					_, _ = tx.Pipelined(ctx, func(pipe Pipeliner) error {
						return pipe.Process(ctx, NewRawWriteToCmd(ctx, watchPanicWriter{}, "incr", watchRedirectKey))
					})
				})
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "transaction whose reply reader panics after the redirect",
			reply: strlenMoved,
			fn: func(tx *Tx, _ string) error {
				return strlenThenPanic(tx, func() {
					_, _ = tx.TxPipelined(ctx, func(pipe Pipeliner) error {
						pipe.Incr(ctx, watchRedirectKey)
						return pipe.Process(ctx, NewRawWriteToCmd(ctx, watchPanicWriter{}, "get", watchRedirectKey))
					})
				})
			},
			is:    isMovedReply,
			write: 1,
		},
		{
			name:  "MOVED with a space after the address",
			reply: func(cmd, moved string) string { return map[string]string{"get": moved + " "}[cmd] },
			fn:    func(tx *Tx, _ string) error { return get(tx) },
			is:    isMovedReply,
		},
		{
			// The error type cannot be compared with ==, which would panic.
			name:  "argument error that wraps MOVED",
			reply: func(string, string) string { return "" },
			fn: func(tx *Tx, moved string) error {
				return tx.Do(ctx, "get", watchErrArg{watchErrs{proto.ParseErrorReply([]byte("-" + moved))}}).Err()
			},
			is: func(err error) bool { _, ok := IsMovedError(err); return ok },
		},
		{
			name: "old MOVED on a reused queued command",
			reply: func(cmd, _ string) string {
				return map[string]string{"set": "TRYAGAIN Multiple keys request during rehashing of slot"}[cmd]
			},
			fn: func(tx *Tx, moved string) error {
				reused := NewIntCmd(ctx, "incr", watchRedirectKey)
				reused.SetErr(proto.ParseErrorReply([]byte("-" + moved)))
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					_ = pipe.Process(ctx, reused)
					pipe.Set(ctx, watchRedirectKey, 1, 0)
					return nil
				})
				return err
			},
			is: IsExecAbortError,
		},
		{
			name: "another queued command rejected",
			reply: func(cmd, moved string) string {
				return map[string]string{"incr": moved, "set": "ERR wrong number of arguments"}[cmd]
			},
			fn: func(tx *Tx, _ string) error {
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Incr(ctx, watchRedirectKey)
					pipe.Set(ctx, watchRedirectKey, 1, 0)
					return nil
				})
				return err
			},
			is: IsExecAbortError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, source, target := newWatchRedirectCluster(t)
			movedSlot := slot
			if tc.slot != 0 {
				movedSlot = tc.slot
			}
			moved := fmt.Sprintf("MOVED %d %s", movedSlot, target.addr)
			source.redirect = func(cmd string, _ bool) string { return tc.reply(cmd, moved) }
			calls := 0
			err := client.Watch(ctx, func(tx *Tx) error {
				calls++
				return tc.fn(tx, moved)
			}, watchRedirectKey)
			if err == nil || !tc.is(err) {
				t.Fatalf("Watch() = %v; want the callback error", err)
			}
			if calls != 1 {
				t.Fatalf("callback ran %d times, want 1", calls)
			}
			if s, d := source.writes(), target.writes(); s != tc.write || d != 0 {
				t.Fatalf("writes: source %d, target %d; want %d, 0", s, d, tc.write)
			}
		})
	}
}

type watchNamedCmd struct {
	*Cmd
	name string
}

func (c watchNamedCmd) Name() string { return c.name }

// watchRenameArg changes the name of a command, and replaces itself in it, when it
// is encoded.
type watchRenameArg struct {
	args []interface{}
	name string
}

func (a watchRenameArg) MarshalBinary() ([]byte, error) {
	a.args[0] = a.name
	for i, arg := range a.args {
		if _, ok := arg.(watchRenameArg); ok {
			a.args[i] = watchRedirectKey
		}
	}
	return []byte(watchRedirectKey), nil
}

type watchErrs []error

func (e watchErrs) Error() string   { return e[0].Error() }
func (e watchErrs) Unwrap() []error { return e }

type watchErrArg struct{ err error }

func (a watchErrArg) MarshalBinary() ([]byte, error) { return nil, a.err }

type watchPanicWriter struct{}

func (watchPanicWriter) Write([]byte) (int, error) { panic("watch test") }

type watchErrWriter struct{ err error }

func (w watchErrWriter) Write([]byte) (int, error) { return 0, w.err }

func isAskReply(err error) bool {
	_, ask, _ := isMovedError(err)
	return ask
}

// Two nodes keep redirecting to each other. Watch must return the last error
// when the attempts run out, and not nil.
func TestClusterWatchCallbackRedirectsRunOut(t *testing.T) {
	ctx := context.Background()
	slot := clusterKeySlot(watchRedirectKey)
	for _, cmd := range []string{"watch", "get", "set"} {
		t.Run(cmd, func(t *testing.T) {
			client, source, target := newWatchRedirectCluster(t)
			redirectTo := func(n *watchRedirectNode) func(string, bool) string {
				return func(c string, _ bool) string {
					if c == cmd {
						return fmt.Sprintf("MOVED %d %s", slot, n.addr)
					}
					return ""
				}
			}
			source.redirect, target.redirect = redirectTo(target), redirectTo(source)
			calls := 0
			err := client.Watch(ctx, func(tx *Tx) error {
				calls++
				if err := tx.Get(ctx, watchRedirectKey).Err(); err != nil {
					return err
				}
				_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
					pipe.Set(ctx, watchRedirectKey, 2, 0)
					return nil
				})
				return err
			}, watchRedirectKey)
			wantCalls := client.opt.MaxRedirects + 1
			if cmd == "watch" {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Errorf("callback ran %d times, want %d", calls, wantCalls)
			}
			// The last attempt ran on target, which redirects to source.
			if cmd == "set" && !IsExecAbortError(err) ||
				cmd != "set" && (!isMovedReply(err) || !strings.HasSuffix(err.Error(), source.addr)) {
				t.Errorf("Watch() = %v; want the last error", err)
			}
		})
	}
}

func TestClusterWatchMaxRedirectsDisabled(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t, func(opt *ClusterOptions) { opt.MaxRedirects = -1 })
	moved := ""
	source.redirect = func(cmd string, _ bool) string {
		if cmd == moved {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	for _, cmd := range []string{"watch", "get"} {
		source.mu.Lock()
		moved = cmd
		source.mu.Unlock()
		err := client.Watch(ctx, func(tx *Tx) error { return tx.Get(ctx, watchRedirectKey).Err() }, watchRedirectKey)
		if !isMovedReply(err) {
			t.Errorf("%s redirected: Watch() = %v; want MOVED", cmd, err)
		}
	}
}

// A transaction that EXEC did not run because a watched key changed does not
// prevent a second run.
func TestClusterWatchFollowsRedirectAfterTxFailed(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t)
	source.failExec = true
	source.redirect = func(cmd string, queued bool) string {
		if cmd == "get" && !queued {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	calls := 0
	err := client.Watch(ctx, func(tx *Tx) error {
		calls++
		_, err := tx.TxPipelined(ctx, func(pipe Pipeliner) error {
			pipe.Incr(ctx, watchRedirectKey)
			return nil
		})
		if err != nil && err != TxFailedErr {
			return err
		}
		return tx.Get(ctx, watchRedirectKey).Err()
	}, watchRedirectKey)
	if err != nil || calls != 2 || source.writes() != 0 || target.writes() != 1 {
		t.Fatalf("Watch() = %v, runs %d, writes %d and %d; want nil, 2, 0 and 1", err, calls, source.writes(), target.writes())
	}
}

// WATCH keeps failing with READONLY. Watch must return that error, and not nil.
func TestClusterWatchReturnsReadOnlyError(t *testing.T) {
	client, source, _ := newWatchRedirectCluster(t)
	source.redirect = func(cmd string, _ bool) string {
		if cmd == "watch" {
			return "READONLY You can't write against a read only replica."
		}
		return ""
	}
	calls := 0
	err := client.Watch(context.Background(), func(*Tx) error { calls++; return nil }, watchRedirectKey)
	if !isReadOnlyError(err) || calls != 0 {
		t.Fatalf("Watch() = %v after %d callback runs; want READONLY after 0", err, calls)
	}
}

// The second attempt of a pipeline breaks the reply stream before STRLEN gets a
// reply, so STRLEN must not keep the MOVED of the first attempt.
func TestClusterWatchCallbackRedirectStaleError(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t, func(opt *ClusterOptions) { opt.MaxRetries = 3 })
	gets := 0
	source.redirect = func(cmd string, _ bool) string {
		switch {
		case cmd == "get":
			gets++
			if gets == 1 {
				return "TRYAGAIN Multiple keys request during rehashing of slot"
			}
			return watchRedirectGarbage
		case cmd == "strlen" && gets == 1:
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	calls := 0
	err := client.Watch(ctx, func(tx *Tx) error {
		calls++
		cmds, _ := tx.Pipelined(ctx, func(pipe Pipeliner) error {
			pipe.Get(ctx, watchRedirectKey)
			pipe.StrLen(ctx, watchRedirectKey)
			return nil
		})
		return cmds[1].Err()
	}, watchRedirectKey)
	if err == nil || isMovedReply(err) || calls != 1 {
		t.Fatalf("Watch() = %v after %d callback runs; want the reply error after 1", err, calls)
	}
}

func TestClusterWatchCallbackRedirectReloadsState(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t)
	var reloads atomic.Int32
	slots := source.slots
	source.slots = func() string { reloads.Add(1); return slots() }
	target.slots = source.slots
	source.redirect = func(cmd string, _ bool) string {
		if cmd == "get" {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	before := int32(-1)
	if err := client.Watch(ctx, func(tx *Tx) error {
		if before < 0 {
			before = reloads.Load()
		}
		return tx.Get(ctx, watchRedirectKey).Err()
	}, watchRedirectKey); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); reloads.Load() == before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the redirect did not reload the cluster state")
		}
	}
}

func TestClusterWatchCallbackRedirectContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, source, target := newWatchRedirectCluster(t)
	source.redirect = func(cmd string, _ bool) string {
		if cmd == "get" {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	calls := 0
	err := client.Watch(ctx, func(tx *Tx) error {
		calls++
		err := tx.Get(ctx, watchRedirectKey).Err()
		cancel()
		return err
	}, watchRedirectKey)
	if !isMovedReply(err) || calls != 1 {
		t.Fatalf("Watch() = %v after %d callback runs; want the callback's MOVED after 1", err, calls)
	}
}

// The second run must watch the keys that Watch got, also when the callback changed
// the slice.
func TestClusterWatchCallbackRedirectKeepsKeys(t *testing.T) {
	ctx := context.Background()
	client, source, target := newWatchRedirectCluster(t)
	source.redirect = func(cmd string, _ bool) string {
		if cmd == "get" {
			return fmt.Sprintf("MOVED %d %s", clusterKeySlot(watchRedirectKey), target.addr)
		}
		return ""
	}
	keys := []string{watchRedirectKey}
	calls := 0
	err := client.Watch(ctx, func(tx *Tx) error {
		calls++
		keys[0] = "{" + watchRedirectKey + "}other"
		return tx.Get(ctx, watchRedirectKey).Err()
	}, keys...)
	target.mu.Lock()
	defer target.mu.Unlock()
	if err != nil || calls != 2 || len(target.watched) != 1 || target.watched[0] != watchRedirectKey {
		t.Fatalf("Watch() = %v after %d callback runs, target watched %q; want nil, 2, %q", err, calls, target.watched, watchRedirectKey)
	}
}
