package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"
)

// sentinelCSCDiscovery supplies protocol replies without relying on global Redis
// fixtures. Real replication and invalidation are covered by the live tests.
type sentinelCSCDiscovery struct {
	mu    sync.Mutex
	addr  string
	epoch uint64
}

func (d *sentinelCSCDiscovery) reply(args []string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if args[0] == "subscribe" {
		var out string
		for i, ch := range args[1:] {
			out += fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, i+1)
		}
		return out
	}
	if args[0] != "sentinel" {
		return ""
	}
	host, port, _ := net.SplitHostPort(d.addr)
	bulk := func(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }
	switch args[1] {
	case "get-master-addr-by-name":
		return "*2\r\n" + bulk(host) + bulk(port)
	case "master":
		return "*8\r\n" + bulk("ip") + bulk(host) + bulk("port") + bulk(port) + bulk("config-epoch") + bulk(strconv.FormatUint(d.epoch, 10)) + bulk("runid") + bulk(d.addr)
	default:
		return "*0\r\n"
	}
}

func (d *sentinelCSCDiscovery) switchTo(addr string) {
	d.mu.Lock()
	d.addr = addr
	d.epoch++
	d.mu.Unlock()
}

func waitSentinelCSC(t testing.TB, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("Sentinel CSC condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func waitSentinelCSCSignal(t testing.TB, signal <-chan struct{}, action string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(6 * time.Second):
		t.Fatalf("timed out waiting for %s", action)
	}
}

func sentinelCSCSubscription(t testing.TB, s *cscPolicyServer) net.Conn {
	t.Helper()
	select {
	case cn := <-s.subscribed:
		return cn
	case <-time.After(5 * time.Second):
		t.Fatal("subscription acknowledgement missing")
		return nil
	}
}

func sentinelCSCSend(t testing.TB, cn net.Conn, channel, payload string) {
	t.Helper()
	if _, err := fmt.Fprintf(cn, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(channel), channel, len(payload), payload); err != nil {
		t.Fatal(err)
	}
}

func sentinelCSCData(t testing.TB, value string) *cscPolicyServer {
	return newCSCPolicyServer(t, func(a []string) string {
		if a[0] == "hello" {
			return "%1\r\n+role\r\n+master\r\n"
		}
		if a[0] == "get" {
			return fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
		}
		return ""
	})
}

func waitSentinelRediscovery(t testing.TB, c *Client) {
	t.Helper()
	f := c.opt.failover
	f.mu.RLock()
	done := f.reconcileDone
	f.mu.RUnlock()
	waitSentinelCSCSignal(t, done, "rediscovery")
}

type sentinelCSCDropDialContext struct{}

func (sentinelCSCDropDialContext) DialHook(next DialHook) DialHook {
	return func(_ context.Context, network, addr string) (net.Conn, error) {
		return next(context.Background(), network, addr)
	}
}
func (sentinelCSCDropDialContext) ProcessHook(next ProcessHook) ProcessHook { return next }
func (sentinelCSCDropDialContext) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

func TestSentinelRoleMismatchChoosesAnotherObserver(t *testing.T) {
	for _, retries := range []int{-1, 1} {
		t.Run(fmt.Sprint("max-retries=", retries), func(t *testing.T) {
			a := newCSCPolicyServer(t, func(args []string) string {
				if args[0] == "hello" {
					return "%1\r\n+role\r\n+replica\r\n"
				}
				return ""
			})
			b := sentinelCSCData(t, "b")
			next := newCSCPolicyServer(t, (&sentinelCSCDiscovery{addr: b.addr}).reply)
			oldDiscovery := &sentinelCSCDiscovery{addr: a.addr}
			old := newCSCPolicyServer(t, func(args []string) string {
				if len(args) > 1 && args[0] == "sentinel" && args[1] == "sentinels" {
					host, port, _ := net.SplitHostPort(next.addr)
					return fmt.Sprintf("*1\r\n*4\r\n+ip\r\n$%d\r\n%s\r\n+port\r\n$%d\r\n%s\r\n", len(host), host, len(port), port)
				}
				return oldDiscovery.reply(args)
			})
			logs := captureCSCPolicyLogs(t)
			c := NewFailoverClient(&FailoverOptions{MasterName: "test", SentinelAddrs: []string{old.addr}, Protocol: 3, MaxRetries: retries})
			defer c.Close()
			ctx := context.Background()
			if retries == -1 {
				err := c.Get(ctx, "key").Err()
				if !errors.Is(err, ErrEndpointChanged) || !strings.Contains(err.Error(), "expected primary") || !strings.Contains(err.Error(), "replica") || !strings.Contains(err.Error(), a.addr) {
					t.Fatalf("role diagnostic=%v", err)
				}
				waitSentinelRediscovery(t, c)
			}
			if got, err := c.Get(ctx, "key").Result(); err != nil || got != "b" {
				t.Fatalf("recovery GET=%q %v", got, err)
			}
			if a.count("get") != 0 || !logs.contains("expected primary at "+a.addr) {
				t.Fatal("role rejection dispatched data or lost its diagnostic")
			}
		})
	}
}

func TestSentinelRoleRecoverySkipsObsoleteLookup(t *testing.T) {
	const oldPrimary = "127.0.0.1:6379"
	const newPrimary = "127.0.0.1:6380"
	next := newCSCPolicyServer(t, (&sentinelCSCDiscovery{addr: newPrimary}).reply)
	host, port, err := net.SplitHostPort(next.addr)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var queries atomic.Int32
	oldDiscovery := &sentinelCSCDiscovery{addr: oldPrimary}
	old := newCSCPolicyServer(t, func(args []string) string {
		if len(args) > 1 && args[0] == "sentinel" {
			switch args[1] {
			case "sentinels":
				return fmt.Sprintf("*1\r\n*4\r\n+ip\r\n$%d\r\n%s\r\n+port\r\n$%d\r\n%s\r\n", len(host), host, len(port), port)
			case "get-master-addr-by-name":
				if queries.Add(1) == 2 {
					close(entered)
					<-release
				}
			}
		}
		return oldDiscovery.reply(args)
	})
	c := NewFailoverClient(&FailoverOptions{MasterName: "test", SentinelAddrs: []string{old.addr}})
	defer c.Close()
	defer close(release)

	f := c.opt.failover
	ctx := context.Background()
	if addr, err := f.MasterAddr(ctx); err != nil || addr != oldPrimary {
		t.Fatalf("initial lookup = %q, %v; want %q", addr, err, oldPrimary)
	}
	oldCtx, cancelOld := context.WithCancel(ctx)
	defer cancelOld()
	go func() { _, _ = f.MasterAddr(oldCtx) }()
	waitSentinelCSCSignal(t, entered, "obsolete primary lookup")
	f.rejectRole(ctx, f.epoch.Load(), "replica", oldPrimary)

	recoveryCtx, cancelRecovery := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRecovery()
	if addr, err := f.MasterAddr(recoveryCtx); err != nil || addr != newPrimary {
		t.Fatalf("recovery lookup = %q, %v; want %q before the obsolete lookup completes", addr, err, newPrimary)
	}
}

func TestSentinelFallbackPreferenceBudget(t *testing.T) {
	for _, scenario := range []string{"deadline", "unbounded", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			data := sentinelCSCData(t, "value")
			d := &sentinelCSCDiscovery{addr: data.addr}
			entered, fallbackReady, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once, readyOnce sync.Once
			defer close(release)
			s := newCSCPolicyServer(t, func(args []string) string {
				if len(args) > 1 && args[0] == "sentinel" && args[1] == "get-master-addr-by-name" {
					select {
					case <-entered:
					case <-release:
					}
					readyOnce.Do(func() { close(fallbackReady) })
				}
				return d.reply(args)
			})
			const blackhole = "blackhole.test:26379"
			opt := &FailoverOptions{MasterName: "test", MaxRetries: -1}
			opt.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr == blackhole {
					once.Do(func() { close(entered) })
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return nil, errors.New("test discovery released")
					}
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}
			f := &sentinelFailover{opt: opt, sentinelAddrs: []string{blackhole, s.addr}, rediscover: s.addr}
			t.Cleanup(func() { _ = f.Close() })
			var ctx context.Context
			var cancel context.CancelFunc
			if scenario == "deadline" {
				ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			result := make(chan error, 1)
			go func() {
				addr, err := f.MasterAddr(ctx)
				if err == nil && addr != data.addr {
					err = fmt.Errorf("discovered %q, expected %s", addr, data.addr)
				}
				result <- err
			}()
			waitSentinelCSCSignal(t, fallbackReady, "fallback response")
			if scenario == "canceled" {
				cancel()
			}
			select {
			case err := <-result:
				if scenario == "canceled" {
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled discovery=%v", err)
					}
				} else if err != nil || ctx.Err() != nil {
					t.Fatalf("fallback did not preserve the caller's budget: %v, ctx=%v", err, ctx.Err())
				}
			case <-time.After(900 * time.Millisecond):
				t.Fatal("peer preference excluded an available fallback indefinitely")
			}
		})
	}
}

func TestSentinelDiscoveryCancellationClosesQueries(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	s := newCSCPolicyServer(t, func([]string) string {
		once.Do(func() { close(entered) })
		<-release
		return "-ERR unavailable\r\n"
	})
	defer close(release)
	f := &sentinelFailover{
		opt:           &FailoverOptions{MasterName: "test", ReadTimeout: -2, WriteTimeout: -2, MaxRetries: -1},
		sentinelAddrs: []string{s.addr},
	}
	t.Cleanup(func() { _ = f.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := f.MasterAddr(ctx); done <- err }()
	waitSentinelCSCSignal(t, entered, "blocked discovery query")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("discovery error=%v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("canceled discovery retained its lock and blocked socket")
	}
}

func TestSentinelOptionsCopyKeepsDiscoveryAlive(t *testing.T) {
	for _, initialized := range []bool{false, true} {
		t.Run(fmt.Sprint("initialized=", initialized), func(t *testing.T) {
			data := sentinelCSCData(t, "value")
			sentinel := newCSCPolicyServer(t, (&sentinelCSCDiscovery{addr: data.addr}).reply)
			child, wrapper, owner, source := func() (*Client, weak.Pointer[Client], weak.Pointer[baseClient], *sentinelFailover) {
				parent := NewFailoverClient(&FailoverOptions{
					MasterName: "test", SentinelAddrs: []string{sentinel.addr}, Protocol: 3, MaxRetries: -1,
				})
				opt := *parent.Options()
				if initialized {
					opt.ConnMaxLifetime = time.Nanosecond
				}
				child := NewClient(&opt)
				if initialized {
					if err := child.Ping(context.Background()).Err(); err != nil {
						t.Fatal(err)
					}
				}
				return child, weak.Make(parent), weak.Make(parent.baseClient), parent.opt.failover
			}()
			defer source.Close()
			defer child.Close()
			waitSentinelCSC(t, func() bool { runtime.GC(); return wrapper.Value() == nil })
			// If the shared base was collected, wait for its asynchronous cleanup
			// before testing the child; otherwise an early GET can mask the bug.
			if owner.Value() == nil {
				waitSentinelCSC(t, func() bool {
					source.mu.RLock()
					defer source.mu.RUnlock()
					return source.closed
				})
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if got, err := child.Get(ctx, "key").Result(); err != nil || got != "value" {
				t.Fatalf("GET after source wrapper GC=%q %v", got, err)
			}
		})
	}
}

func TestSentinelOptionsCopyReleasesDiscovery(t *testing.T) {
	owner, source := func() (weak.Pointer[baseClient], *sentinelFailover) {
		parent := NewFailoverClient(&FailoverOptions{MasterName: "test", SentinelAddrs: []string{"127.0.0.1:1"}})
		child := NewClient(parent.Options())
		if err := child.Close(); err != nil {
			t.Fatal(err)
		}
		return weak.Make(parent.baseClient), parent.opt.failover
	}()
	defer source.Close()
	waitSentinelCSC(t, func() bool {
		runtime.GC()
		source.mu.RLock()
		defer source.mu.RUnlock()
		return owner.Value() == nil && source.closed
	})
}

func TestSentinelRoleDiagnosticOnce(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprint("resp=", protocol), func(t *testing.T) {
			data := newCSCPolicyServer(t, func(args []string) string {
				if args[0] == "hello" {
					if args[1] == "2" {
						return "*2\r\n+role\r\n+replica\r\n"
					}
					return "%1\r\n+role\r\n+replica\r\n"
				}
				return ""
			})
			sentinel := newCSCPolicyServer(t, (&sentinelCSCDiscovery{addr: data.addr}).reply)
			logs := captureCSCPolicyLogs(t)
			c := NewFailoverClient(&FailoverOptions{MasterName: "test", SentinelAddrs: []string{sentinel.addr}, Protocol: protocol, MaxRetries: -1})
			defer c.Close()
			for range 2 {
				err := c.Get(context.Background(), "key").Err()
				if !errors.Is(err, ErrEndpointChanged) || !strings.Contains(err.Error(), "replica") || !strings.Contains(err.Error(), data.addr) {
					t.Fatalf("role diagnostic=%v", err)
				}
				waitSentinelRediscovery(t, c)
			}
			logs.mu.Lock()
			warnings := 0
			for _, message := range logs.messages {
				if strings.Contains(message, "expected primary at "+data.addr) {
					warnings++
				}
			}
			logs.mu.Unlock()
			if warnings != 1 || data.count("get") != 0 {
				t.Fatalf("warnings=%d, data commands=%d", warnings, data.count("get"))
			}
		})
	}
}

func TestSentinelLateDialWithoutCache(t *testing.T) {
	for _, drop := range []bool{false, true} {
		t.Run(fmt.Sprint(drop), func(t *testing.T) {
			a, b := sentinelCSCData(t, "a"), sentinelCSCData(t, "b")
			d := &sentinelCSCDiscovery{addr: a.addr}
			sentinel := newCSCPolicyServer(t, d.reply)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			releaseDial := sync.OnceFunc(func() { close(release) })
			c := NewFailoverClient(&FailoverOptions{MasterName: "test", SentinelAddrs: []string{sentinel.addr}, MaxRetries: -1, Protocol: 3, Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr == a.addr {
					once.Do(func() { close(entered); <-release })
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}})
			defer c.Close()
			defer releaseDial()
			if drop {
				c.AddHook(sentinelCSCDropDialContext{})
			}
			done := make(chan error, 1)
			go func() {
				got, err := c.Get(context.Background(), "key").Result()
				if err == nil && got != "b" {
					err = fmt.Errorf("got %q", got)
				}
				done <- err
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("dial never started")
			}
			sub := sentinelCSCSubscription(t, sentinel)
			d.switchTo(b.addr)
			h1, p1, _ := net.SplitHostPort(a.addr)
			h2, p2, _ := net.SplitHostPort(b.addr)
			before := c.opt.failover.epoch.Load()
			sentinelCSCSend(t, sub, "+switch-master", fmt.Sprintf("test %s %s %s %s", h1, p1, h2, p2))
			waitSentinelCSC(t, func() bool { return c.opt.failover.epoch.Load() > before })
			releaseDial()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("late dial hung")
			}
			if a.count("get") != 0 {
				t.Fatal("obsolete primary received data command")
			}
		})
	}
}

func TestSentinelRoleRecoverySkipsStalledObserverWithoutCache(t *testing.T) {
	a := newCSCPolicyServer(t, func(args []string) string {
		if args[0] == "hello" {
			return "%1\r\n+role\r\n+replica\r\n"
		}
		return ""
	})
	b := sentinelCSCData(t, "b")
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	stalled := newCSCPolicyServer(t, func(args []string) string {
		once.Do(func() { close(entered) })
		<-release
		return "-ERR unavailable\r\n"
	})
	goodDiscovery := &sentinelCSCDiscovery{addr: b.addr}
	good := newCSCPolicyServer(t, func(args []string) string {
		if len(args) > 1 && args[0] == "sentinel" && args[1] == "get-master-addr-by-name" {
			// Prove the losing query has entered blocking socket I/O.
			select {
			case <-entered:
			case <-release:
			}
		}
		return goodDiscovery.reply(args)
	})
	oldDiscovery := &sentinelCSCDiscovery{addr: a.addr}
	old := newCSCPolicyServer(t, func(args []string) string {
		if len(args) > 1 && args[0] == "sentinel" && args[1] == "sentinels" {
			reply := "*2\r\n"
			for _, addr := range []string{stalled.addr, good.addr} {
				host, port, _ := net.SplitHostPort(addr)
				reply += fmt.Sprintf("*4\r\n+ip\r\n$%d\r\n%s\r\n+port\r\n$%d\r\n%s\r\n", len(host), host, len(port), port)
			}
			return reply
		}
		return oldDiscovery.reply(args)
	})
	opt := &FailoverOptions{MasterName: "test", SentinelAddrs: []string{old.addr}, Protocol: 3, DialTimeout: 2 * time.Second, MaxRetries: -1}
	c := NewFailoverClient(opt)
	defer c.Close()
	if err := c.Get(context.Background(), "key").Err(); !errors.Is(err, ErrEndpointChanged) {
		t.Fatalf("role error=%v", err)
	}
	result := make(chan error, 2)
	for range 2 {
		go func() {
			got, err := c.opt.failover.MasterAddr(context.Background())
			if err == nil && got != b.addr {
				err = fmt.Errorf("discovered %q, expected %s", got, b.addr)
			}
			result <- err
		}()
	}
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	for range 2 {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-timer.C:
			releaseOnce.Do(func() { close(release) })
			t.Fatal("stalled Sentinel blocked healthy recovery and concurrent acquisition")
		}
	}
	// Let source reconciliation finish before requiring this no-retry GET to succeed.
	waitSentinelRediscovery(t, c)
	if got, err := c.Get(context.Background(), "key").Result(); err != nil || got != "b" {
		t.Fatalf("recovery GET=%q %v", got, err)
	}
}
