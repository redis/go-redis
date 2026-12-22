package redis

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// newSingleNodeRetryClient returns a cluster client whose only node is served
// by srv.
func newSingleNodeRetryClient(t *testing.T, srv string) *ClusterClient {
	t.Helper()
	return newSingleNodeRetryClientWithTimeout(t, srv, 0)
}

// newSingleNodeRetryClientWithTimeout is newSingleNodeRetryClient with a read
// timeout, for tests that make a reply arrive late.
func newSingleNodeRetryClientWithTimeout(t *testing.T, srv string, readTimeout time.Duration) *ClusterClient {
	t.Helper()
	client := NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		ReadTimeout:              readTimeout,
		DisableIdentity:          true,
		MaxRedirects:             3,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: "node-1.example:6379"}}}}, nil
		},
		Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, "127.0.0.1"+srv)
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestClusterPipelineRetryDoesNotReplaySuccessfulCmds tests a batch whose first
// reply is a retryable Redis error while a later command already succeeded.
// Only the command Redis asked to retry may be sent again; replaying the
// successful INCR would apply it twice.
func TestClusterPipelineRetryDoesNotReplaySuccessfulCmds(t *testing.T) {
	for _, retryable := range []string{
		"-TRYAGAIN Multiple keys request during rehashing of slot\r\n",
		"-LOADING Redis is loading the dataset in memory\r\n",
		"-READONLY You can't write against a read only replica.\r\n",
		"-CLUSTERDOWN The cluster is down\r\n",
	} {
		t.Run(retryable[1:9], func(t *testing.T) {
			var mu sync.Mutex
			var sent []string
			var incrs atomic.Int32
			var failed atomic.Bool
			srv := newClusterCSCTestServer(t, func(cmd string) string {
				if cmd == "hello" {
					return "%0\r\n"
				}
				mu.Lock()
				sent = append(sent, cmd)
				mu.Unlock()
				switch cmd {
				case "set":
					if !failed.Swap(true) {
						return retryable
					}
				case "incr":
					return fmt.Sprintf(":%d\r\n", incrs.Add(1))
				}
				return "+OK\r\n"
			})
			client := newSingleNodeRetryClient(t, srv)
			ctx := context.Background()

			var set *StatusCmd
			var incr *IntCmd
			_, err := client.Pipelined(ctx, func(pipe Pipeliner) error {
				set = pipe.Set(ctx, "key", "v", 0)
				incr = pipe.Incr(ctx, "counter")
				return nil
			})
			if err != nil {
				t.Fatalf("exec error: %q; want nil", err)
			}
			if err := set.Err(); err != nil {
				t.Fatalf("set error: %q; want nil", err)
			}
			if val, err := incr.Result(); err != nil || val != 1 {
				t.Fatalf("incr %d, error: %q; want 1, nil", val, err)
			}
			if n := incrs.Load(); n != 1 {
				mu.Lock()
				defer mu.Unlock()
				t.Fatalf("server applied %d INCRs, want 1 (sent %v)", n, sent)
			}
		})
	}
}

// TestClusterPipelineRetryKeepsFinalErrorReplies tests that an error reply
// which is not retryable is final: when another command in the batch is
// retried, the command that failed for good must not be sent again.
func TestClusterPipelineRetryKeepsFinalErrorReplies(t *testing.T) {
	var incrs atomic.Int32
	var failed atomic.Bool
	srv := newClusterCSCTestServer(t, func(cmd string) string {
		switch cmd {
		case "hello":
			return "%0\r\n"
		case "set":
			if !failed.Swap(true) {
				return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
			}
		case "incr":
			incrs.Add(1)
			return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
		}
		return "+OK\r\n"
	})
	client := newSingleNodeRetryClient(t, srv)
	ctx := context.Background()

	var set *StatusCmd
	var incr *IntCmd
	_, _ = client.Pipelined(ctx, func(pipe Pipeliner) error {
		set = pipe.Set(ctx, "key", "v", 0)
		incr = pipe.Incr(ctx, "counter")
		return nil
	})

	if err := set.Err(); err != nil {
		t.Fatalf("set error: %q; want nil", err)
	}
	if err := incr.Err(); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Fatalf("incr error: %v; want WRONGTYPE", err)
	}
	if n := incrs.Load(); n != 1 {
		t.Fatalf("server received %d INCRs, want 1", n)
	}
}

// TestClusterPipelineReadErrorRetriesOnlyUnreadCmds tests a connection that
// fails while the replies are read. The commands whose replies were already
// read must not be sent again, and the ones that were not read must be.
func TestClusterPipelineReadErrorRetriesOnlyUnreadCmds(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	srv := newClusterCSCTestServer(t, func(cmd string) string {
		if cmd == "hello" {
			return "%0\r\n"
		}
		mu.Lock()
		counts[cmd]++
		n := counts[cmd]
		mu.Unlock()
		switch cmd {
		case "incr":
			return fmt.Sprintf(":%d\r\n", n)
		case "del":
			return ":1\r\n"
		case "get":
			if n == 1 {
				// Reply after the client's read timeout expired.
				time.Sleep(3 * time.Second / 5)
			}
			return "$2\r\nok\r\n"
		}
		return "+OK\r\n"
	})
	client := NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		DisableIdentity:          true,
		ReadTimeout:              200 * time.Millisecond,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: "node-1.example:6379"}}}}, nil
		},
		Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, "127.0.0.1"+srv)
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	var set *StatusCmd
	var incr *IntCmd
	var get *StringCmd
	var del *IntCmd
	_, err := client.Pipelined(ctx, func(pipe Pipeliner) error {
		set = pipe.Set(ctx, "key", "v", 0)
		incr = pipe.Incr(ctx, "counter")
		get = pipe.Get(ctx, "key")
		del = pipe.Del(ctx, "other")
		return nil
	})
	if err != nil {
		t.Fatalf("exec error: %q; want nil", err)
	}
	if val, err := get.Result(); err != nil || val != "ok" {
		t.Fatalf("get %q, error: %q; want ok, nil", val, err)
	}
	if val, err := incr.Result(); err != nil || val != 1 {
		t.Fatalf("incr %d, error: %q; want 1, nil", val, err)
	}
	if err := set.Err(); err != nil {
		t.Fatalf("set error: %q; want nil", err)
	}
	if err := del.Err(); err != nil {
		t.Fatalf("del error: %q; want nil", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for cmd, want := range map[string]int{"set": 1, "incr": 1, "get": 2, "del": 1} {
		if counts[cmd] != want {
			t.Errorf("server received %d %s, want %d", counts[cmd], cmd, want)
		}
	}
}

// TestClusterPipelineRetryResendsDurabilityBarrier tests that a batch with WAIT
// or WAITAOF is retried as a whole. The barrier only covers the writes that ran
// before it on its connection, so retrying it alone, or keeping its reply
// while an earlier write is retried, would acknowledge a write that has not
// been replicated.
func TestClusterPipelineRetryResendsDurabilityBarrier(t *testing.T) {
	for _, barrier := range []string{"wait", "waitaof"} {
		t.Run(barrier, func(t *testing.T) {
			var mu sync.Mutex
			counts := map[string]int{}
			var failed atomic.Bool
			srv := newClusterCSCTestServer(t, func(cmd string) string {
				if cmd == "hello" {
					return "%0\r\n"
				}
				mu.Lock()
				counts[cmd]++
				mu.Unlock()
				switch cmd {
				case "set":
					if !failed.Swap(true) {
						return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
					}
				case "wait":
					return ":1\r\n"
				case "waitaof":
					return "*2\r\n:1\r\n:1\r\n"
				}
				return "+OK\r\n"
			})
			client := newSingleNodeRetryClient(t, srv)
			ctx := context.Background()

			var set *StatusCmd
			var barrierCmd *Cmd
			_, err := client.Pipelined(ctx, func(pipe Pipeliner) error {
				set = pipe.Set(ctx, "key", "v", 0)
				if barrier == "wait" {
					barrierCmd = pipe.Do(ctx, "wait", 1, 0)
				} else {
					barrierCmd = pipe.Do(ctx, "waitaof", 1, 1, 0)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("exec error: %q; want nil", err)
			}
			if err := set.Err(); err != nil {
				t.Fatalf("set error: %q; want nil", err)
			}
			if err := barrierCmd.Err(); err != nil {
				t.Fatalf("%s error: %q; want nil", barrier, err)
			}

			mu.Lock()
			defer mu.Unlock()
			for cmd, want := range map[string]int{"set": 2, barrier: 2} {
				if counts[cmd] != want {
					t.Errorf("server received %d %s, want %d", counts[cmd], cmd, want)
				}
			}
		})
	}
}

// TestClusterPipelineRetryAppliesHImportBookkeeping tests that a successful
// HIMPORT PREPARE is sent again when the batch is retried. The registry is
// updated only for a batch that completed, so skipping it would leave the
// fieldset unregistered although the caller saw it succeed.
func TestClusterPipelineRetryAppliesHImportBookkeeping(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	srv := newClusterCSCTestServer(t, func(cmd string) string {
		if cmd == "hello" {
			return "%0\r\n"
		}
		mu.Lock()
		counts[cmd]++
		n := counts[cmd]
		mu.Unlock()
		if cmd == "get" {
			if n == 1 {
				// Reply after the client's read timeout expired.
				time.Sleep(3 * time.Second / 5)
			}
			return "$2\r\nok\r\n"
		}
		return "+OK\r\n"
	})
	client := NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		DisableIdentity:          true,
		ReadTimeout:              200 * time.Millisecond,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: "node-1.example:6379"}}}}, nil
		},
		Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, "127.0.0.1"+srv)
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	var prep *StatusCmd
	var get *StringCmd
	_, err := client.Pipelined(ctx, func(pipe Pipeliner) error {
		prep = pipe.HImportPrepare(ctx, "fs", "a", "b")
		get = pipe.Get(ctx, "key")
		return nil
	})
	if err != nil {
		t.Fatalf("exec error: %q; want nil", err)
	}
	if err := prep.Err(); err != nil {
		t.Fatalf("prepare error: %q; want nil", err)
	}
	if val, err := get.Result(); err != nil || val != "ok" {
		t.Fatalf("get %q, error: %q; want ok, nil", val, err)
	}
	if _, registered := client.himport.lookup("fs"); !registered {
		t.Fatal("fieldset fs is not registered after a successful PREPARE")
	}
}

// TestClusterPipelineBarrierReadErrorResendsWrites tests a connection that fails
// while the reply of a WAIT is read. The retry runs on a new connection, which
// has not seen the earlier SET, so the SET must run again before the WAIT.
func TestClusterPipelineBarrierReadErrorResendsWrites(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	srv := newClusterCSCTestServer(t, func(cmd string) string {
		if cmd == "hello" {
			return "%0\r\n"
		}
		mu.Lock()
		counts[cmd]++
		n := counts[cmd]
		mu.Unlock()
		if cmd == "wait" {
			if n == 1 {
				// Reply after the client's read timeout expired.
				time.Sleep(3 * time.Second / 5)
			}
			return ":1\r\n"
		}
		return "+OK\r\n"
	})
	client := newSingleNodeRetryClientWithTimeout(t, srv, 200*time.Millisecond)
	ctx := context.Background()

	var set *StatusCmd
	var wait *Cmd
	_, err := client.Pipelined(ctx, func(pipe Pipeliner) error {
		set = pipe.Set(ctx, "key", "v", 0)
		wait = pipe.Do(ctx, "wait", 1, 0)
		return nil
	})
	if err != nil {
		t.Fatalf("exec error: %q; want nil", err)
	}
	if err := set.Err(); err != nil {
		t.Fatalf("set error: %q; want nil", err)
	}
	if err := wait.Err(); err != nil {
		t.Fatalf("wait error: %q; want nil", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for cmd, want := range map[string]int{"set": 2, "wait": 2} {
		if counts[cmd] != want {
			t.Errorf("server received %d %s, want %d", counts[cmd], cmd, want)
		}
	}
}
