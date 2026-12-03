package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryBudgetTokenBucket(t *testing.T) {
	t.Run("disabled configs return nil and allow all retries", func(t *testing.T) {
		for _, cfg := range []*RetryBudgetConfig{
			nil,
			{Ratio: 0},
			{Ratio: -0.1},
			{Ratio: math.NaN()},
		} {
			b := newRetryBudget(cfg)
			if b != nil {
				t.Fatalf("expected nil retryBudget for %+v", cfg)
			}
			for i := 0; i < 5; i++ {
				if !b.AllowRetry() {
					t.Fatalf("nil budget should always allow retry")
				}
			}
			b.RecordSuccess() // must not panic
		}
	})

	t.Run("one-in-thousand ratio enforces strict steady-state throttling", func(t *testing.T) {
		b := newRetryBudget(&RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		})
		if b == nil {
			t.Fatal("expected non-nil retryBudget")
		}

		// Initial burst allows 1 retry.
		if !b.AllowRetry() {
			t.Fatal("expected initial burst retry to be allowed")
		}
		// Immediately exhausted.
		if b.AllowRetry() {
			t.Fatal("expected second retry to be denied while bucket is empty")
		}

		// 999 successes are not enough for 1 token at 0.001 ratio.
		for i := 0; i < 999; i++ {
			b.RecordSuccess()
		}
		if b.AllowRetry() {
			t.Fatal("expected retry to be denied after 999 successes")
		}

		// The 1000th success completes 1 token.
		b.RecordSuccess()
		if !b.AllowRetry() {
			t.Fatal("expected retry to be allowed after 1000 successes")
		}
		if b.AllowRetry() {
			t.Fatal("expected bucket to be empty again after consuming token")
		}
	})

	t.Run("max tokens caps accumulated burst", func(t *testing.T) {
		b := newRetryBudget(&RetryBudgetConfig{
			Ratio:     1.5, // clamped to 1.0
			MaxTokens: 3,
		})
		for i := 0; i < 100; i++ {
			b.RecordSuccess()
		}
		for i := 0; i < 3; i++ {
			if !b.AllowRetry() {
				t.Fatalf("expected retry %d/3 to be allowed", i+1)
			}
		}
		if b.AllowRetry() {
			t.Fatal("expected retry beyond MaxTokens to be denied")
		}
	})

	t.Run("default max tokens when unset", func(t *testing.T) {
		b := newRetryBudget(&RetryBudgetConfig{Ratio: 0.1})
		for i := 0; i < defaultRetryBudgetMaxTokens; i++ {
			if !b.AllowRetry() {
				t.Fatalf("expected retry %d/%d to be allowed", i+1, defaultRetryBudgetMaxTokens)
			}
		}
		if b.AllowRetry() {
			t.Fatal("expected retry beyond default MaxTokens to be denied")
		}
	})

	t.Run("huge max tokens does not overflow on init or replenish", func(t *testing.T) {
		b := newRetryBudget(&RetryBudgetConfig{
			Ratio:     1.0,
			MaxTokens: math.MaxInt,
		})
		if b.maxScaled <= 0 {
			t.Fatalf("expected positive maxScaled, got %d", b.maxScaled)
		}
		// Simulate a partially-drained bucket near maxScaled and replenish.
		b.tokens.Store(b.maxScaled - 1)
		b.RecordSuccess()
		if got := b.tokens.Load(); got != b.maxScaled {
			t.Fatalf("tokens = %d, want %d (must not overflow)", got, b.maxScaled)
		}
		if !b.AllowRetry() {
			t.Fatal("expected retry to be allowed after replenish")
		}
	})
}

func TestRetryBudgetConcurrent(t *testing.T) {
	const (
		workers       = 8
		successesEach = 500
		ratio         = 0.01
		maxTokens     = 2
	)

	b := newRetryBudget(&RetryBudgetConfig{
		Ratio:     ratio,
		MaxTokens: maxTokens,
	})

	var allowed atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := 0; i < successesEach; i++ {
				b.RecordSuccess()
				if b.AllowRetry() {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	maxPossible := int64(maxTokens) + int64(float64(workers*successesEach)*ratio)
	if got := allowed.Load(); got > maxPossible {
		t.Fatalf("allowed retries = %d, exceeds theoretical upper bound %d", got, maxPossible)
	}
}

// startFakeRESPServer serves a single in-memory RESP connection over net.Pipe,
// calling handler for each parsed command name and returning the raw RESP reply.
func startFakeRESPConn(handler func(cmdName string, args []string) string) net.Conn {
	clientConn, serverConn := net.Pipe()
	go func() {
		defer serverConn.Close()
		br := bufio.NewReader(serverConn)
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if !strings.HasPrefix(line, "*") {
				return
			}
			var n int
			if _, err := fmt.Sscanf(line, "*%d", &n); err != nil || n <= 0 {
				return
			}
			args := make([]string, 0, n)
			for i := 0; i < n; i++ {
				hdr, err := br.ReadString('\n')
				if err != nil {
					return
				}
				var l int
				if _, err := fmt.Sscanf(strings.TrimRight(hdr, "\r\n"), "$%d", &l); err != nil {
					return
				}
				buf := make([]byte, l+2)
				if _, err := io.ReadFull(br, buf); err != nil {
					return
				}
				args = append(args, string(buf[:l]))
			}
			cmdName := strings.ToLower(args[0])
			reply := handler(cmdName, args)
			if _, err := serverConn.Write([]byte(reply)); err != nil {
				return
			}
		}
	}()
	return clientConn
}

func TestClientRetryBudgetThrottlesFailures(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64
	var failMode atomic.Bool
	var nilMode atomic.Bool

	rdb := NewClient(&Options{
		Addr:                     "127.0.0.1:6379",
		Protocol:                 2,
		MaxRetries:               3,
		MinRetryBackoff:          -1,
		MaxRetryBackoff:          -1,
		DisableIdentity:          true,
		MaintNotificationsConfig: nil,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001, // 1 retry per 1000 successes
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					if failMode.Load() {
						return "-LOADING Redis is loading the dataset in memory\r\n"
					}
					if nilMode.Load() {
						return "$-1\r\n"
					}
					return "$2\r\nok\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer rdb.Close()

	// 1. Failing command consumes the single burst token: 1 initial + 1 retry = 2 attempts (not 4).
	failMode.Store(true)
	getAttempts.Store(0)
	if err := rdb.Get(ctx, "k").Err(); err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("first failing command attempts = %d, want 2 (1 initial + 1 burst retry)", got)
	}

	// 2. Next failing command has 0 tokens left: 1 attempt only (0 retries).
	getAttempts.Store(0)
	if err := rdb.Get(ctx, "k").Err(); err == nil {
		t.Fatal("expected LOADING error")
	}
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("throttled failing command attempts = %d, want 1 (0 retries)", got)
	}

	// 3. Replenish with 1000 successful commands (500 values + 500 redis.Nil cache misses).
	failMode.Store(false)
	for i := 0; i < 500; i++ {
		if err := rdb.Get(ctx, "k").Err(); err != nil {
			t.Fatalf("unexpected error on success %d: %v", i, err)
		}
	}
	nilMode.Store(true)
	for i := 0; i < 500; i++ {
		if err := rdb.Get(ctx, "missing").Err(); err != Nil {
			t.Fatalf("expected redis.Nil on miss %d, got %v", i, err)
		}
	}

	// 4. Now 1 retry token is available again: 1 initial + 1 retry = 2 attempts.
	failMode.Store(true)
	getAttempts.Store(0)
	if err := rdb.Get(ctx, "k").Err(); err == nil {
		t.Fatal("expected LOADING error")
	}
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("replenished failing command attempts = %d, want 2", got)
	}
}

func TestClusterRetryBudgetExemptsMovedAndAsk(t *testing.T) {
	ctx := context.Background()
	const (
		node1Addr = "127.0.0.1:17001"
		node2Addr = "127.0.0.1:17002"
	)

	var node1Attempts atomic.Int64
	var node2Attempts atomic.Int64
	var mode atomic.Int32 // 0=TRYAGAIN, 1=MOVED, 2=ASK

	cc := NewClusterClient(&ClusterOptions{
		Addrs:           []string{node1Addr},
		Protocol:        2,
		MaxRedirects:    3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		ClusterSlots: func(ctx context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{
				{
					Start: 0,
					End:   16383,
					Nodes: []ClusterNode{{Addr: node1Addr}},
				},
			}, nil
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "asking" {
					return "+OK\r\n"
				}
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					if addr == node1Addr {
						node1Attempts.Add(1)
						switch mode.Load() {
						case 0:
							return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
						case 1:
							return fmt.Sprintf("-MOVED 0 %s\r\n", node2Addr)
						case 2:
							return fmt.Sprintf("-ASK 0 %s\r\n", node2Addr)
						}
					}
					if addr == node2Addr {
						node2Attempts.Add(1)
						return "$5\r\nhello\r\n"
					}
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer cc.Close()

	// 1. Exhaust the single burst token with a TRYAGAIN failure (2 attempts: 1 initial + 1 retry).
	mode.Store(0)
	node1Attempts.Store(0)
	if err := cc.Get(ctx, "foo").Err(); err == nil || !strings.Contains(err.Error(), "TRYAGAIN") {
		t.Fatalf("expected TRYAGAIN error, got %v", err)
	}
	if got := node1Attempts.Load(); got != 2 {
		t.Fatalf("first TRYAGAIN attempts = %d, want 2", got)
	}

	// 2. Subsequent TRYAGAIN is throttled to 1 attempt (0 retries).
	node1Attempts.Store(0)
	if err := cc.Get(ctx, "foo").Err(); err == nil {
		t.Fatal("expected TRYAGAIN error")
	}
	if got := node1Attempts.Load(); got != 1 {
		t.Fatalf("throttled TRYAGAIN attempts = %d, want 1", got)
	}

	// 3. Even with 0 tokens in the budget, MOVED redirect MUST still succeed.
	mode.Store(1)
	node1Attempts.Store(0)
	node2Attempts.Store(0)
	val, err := cc.Get(ctx, "foo").Result()
	if err != nil {
		t.Fatalf("expected MOVED redirect to bypass retry budget, got err: %v", err)
	}
	if val != "hello" {
		t.Fatalf("MOVED value = %q, want %q", val, "hello")
	}
	if node1Attempts.Load() != 1 || node2Attempts.Load() != 1 {
		t.Fatalf("MOVED attempts: node1=%d node2=%d, want 1 and 1", node1Attempts.Load(), node2Attempts.Load())
	}

	// 4. Even with 0 tokens in the budget (only 0.001 deposited by step 3), ASK redirect MUST still succeed.
	mode.Store(2)
	node1Attempts.Store(0)
	node2Attempts.Store(0)
	val, err = cc.Get(ctx, "foo").Result()
	if err != nil {
		t.Fatalf("expected ASK redirect to bypass retry budget, got err: %v", err)
	}
	if val != "hello" {
		t.Fatalf("ASK value = %q, want %q", val, "hello")
	}
	if node1Attempts.Load() != 1 || node2Attempts.Load() != 1 {
		t.Fatalf("ASK attempts: node1=%d node2=%d, want 1 and 1", node1Attempts.Load(), node2Attempts.Load())
	}
}

func TestRetryBudgetOptionPropagation(t *testing.T) {
	cfg := &RetryBudgetConfig{Ratio: 0.001, MaxTokens: 5}

	opt := &Options{Addr: "localhost:6379", RetryBudget: cfg}
	cloned := opt.clone()
	if cloned.RetryBudget == nil || *cloned.RetryBudget != *cfg {
		t.Fatalf("Options.clone dropped RetryBudget: %+v", cloned.RetryBudget)
	}
	if cloned.RetryBudget == cfg {
		t.Fatal("Options.clone should deep-copy RetryBudget")
	}

	fo := &FailoverOptions{
		MasterName:    "mymaster",
		SentinelAddrs: []string{"localhost:26379"},
		RetryBudget:   cfg,
	}
	if got := fo.clientOptions().RetryBudget; got == nil || *got != *cfg {
		t.Fatalf("FailoverOptions.clientOptions dropped RetryBudget: %+v", got)
	}
	if got := fo.clusterOptions().RetryBudget; got == nil || *got != *cfg {
		t.Fatalf("FailoverOptions.clusterOptions dropped RetryBudget: %+v", got)
	}

	uo := &UniversalOptions{
		Addrs:       []string{"localhost:6379"},
		MasterName:  "mymaster",
		RetryBudget: cfg,
	}
	if got := uo.Simple().RetryBudget; got == nil || *got != *cfg {
		t.Fatalf("UniversalOptions.Simple dropped RetryBudget: %+v", got)
	}
	if got := uo.Cluster().RetryBudget; got == nil || *got != *cfg {
		t.Fatalf("UniversalOptions.Cluster dropped RetryBudget: %+v", got)
	}
	if got := uo.Failover().RetryBudget; got == nil || *got != *cfg {
		t.Fatalf("UniversalOptions.Failover dropped RetryBudget: %+v", got)
	}

	// Verify Ring accepts RetryBudget and doesn't share caller pointer.
	ring := NewRing(&RingOptions{
		Addrs:       map[string]string{"s1": "localhost:6379"},
		RetryBudget: cfg,
		DialTimeout: time.Millisecond,
	})
	defer ring.Close()
	if ring.retryBudget == nil {
		t.Fatal("expected Ring.retryBudget to be initialized")
	}
}

func TestRetryBudgetBatchMethods(t *testing.T) {
	b := newRetryBudget(&RetryBudgetConfig{
		Ratio:     0.001,
		MaxTokens: 2,
	})

	// Requesting more than MaxTokens must fail without consuming existing tokens.
	if b.AllowRetryN(3) {
		t.Fatal("expected AllowRetryN(3) to fail when MaxTokens=2")
	}
	if b.AllowRetryN(math.MaxInt) {
		t.Fatal("expected AllowRetryN(math.MaxInt) to fail without overflow")
	}
	// Existing 2 tokens should still be intact.
	if !b.AllowRetryN(2) {
		t.Fatal("expected AllowRetryN(2) to succeed")
	}
	if b.AllowRetry() {
		t.Fatal("expected bucket to be empty after consuming 2 tokens")
	}

	// Replenish 1000 successes in a single batch call -> 1 token.
	b.RecordSuccessN(1000)
	if !b.AllowRetryN(1) {
		t.Fatal("expected AllowRetryN(1) to succeed after RecordSuccessN(1000)")
	}
	if b.AllowRetry() {
		t.Fatal("expected bucket to be empty again")
	}

	// Huge batch replenish must clamp to MaxTokens without overflow.
	b.RecordSuccessN(math.MaxInt)
	if !b.AllowRetryN(2) {
		t.Fatal("expected AllowRetryN(2) to succeed after clamped replenish")
	}
	if b.AllowRetry() {
		t.Fatal("expected bucket to be capped at MaxTokens=2")
	}
}

func TestClientConnAndWatchShareRetryBudget(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64

	rdb := NewClient(&Options{
		Addr:            "127.0.0.1:6379",
		Protocol:        2,
		MaxRetries:      3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					return "-LOADING Redis is loading the dataset in memory\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer rdb.Close()

	// Exhaust parent's single burst token.
	_ = rdb.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("parent attempts = %d, want 2", got)
	}

	// Client.Conn() must share parent's exhausted budget (0 retries).
	conn := rdb.Conn()
	defer conn.Close()
	if conn.retryBudget != rdb.retryBudget {
		t.Fatal("Conn() did not inherit parent retryBudget")
	}
	getAttempts.Store(0)
	_ = conn.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("Conn().Get attempts = %d, want 1 (0 retries)", got)
	}

	// Client.EphemeralConn() must share parent's exhausted budget (0 retries).
	eph := rdb.EphemeralConn()
	defer eph.Close()
	if eph.retryBudget != rdb.retryBudget {
		t.Fatal("EphemeralConn() did not inherit parent retryBudget")
	}
	getAttempts.Store(0)
	_ = eph.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("EphemeralConn().Get attempts = %d, want 1 (0 retries)", got)
	}

	// Client.Watch() Tx must share parent's exhausted budget (0 retries).
	getAttempts.Store(0)
	_ = rdb.Watch(ctx, func(tx *Tx) error {
		if tx.retryBudget != rdb.retryBudget {
			t.Fatal("Watch Tx did not inherit parent retryBudget")
		}
		return tx.Get(ctx, "k").Err()
	}, "k")
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("Watch Tx.Get attempts = %d, want 1 (0 retries)", got)
	}
}

func TestClientPipelineRetryBudgetPerCommand(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64
	var failMode atomic.Bool

	rdb := NewClient(&Options{
		Addr:            "127.0.0.1:6379",
		Protocol:        2,
		MaxRetries:      3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.01, // 100 commands -> 1 token
			MaxTokens: 2,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					if failMode.Load() {
						return "-LOADING Redis is loading the dataset in memory\r\n"
					}
					if len(args) > 1 && args[1] == "miss" {
						return "$-1\r\n"
					}
					return "$2\r\nok\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer rdb.Close()

	// 1. Batch of 3 commands exceeds MaxTokens=2: must not retry (3 attempts, not 6).
	failMode.Store(true)
	getAttempts.Store(0)
	pipe := rdb.Pipeline()
	pipe.Get(ctx, "a")
	pipe.Get(ctx, "b")
	pipe.Get(ctx, "c")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 3 {
		t.Fatalf("3-cmd pipeline attempts = %d, want 3 (0 retries when batch > MaxTokens)", got)
	}

	// 2. Batch of 2 commands consumes the 2 burst tokens -> retries once (4 attempts total).
	getAttempts.Store(0)
	pipe = rdb.Pipeline()
	pipe.Get(ctx, "a")
	pipe.Get(ctx, "b")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 4 {
		t.Fatalf("2-cmd pipeline attempts = %d, want 4 (1 initial + 1 retry)", got)
	}

	// 3. Bucket is now empty: another 2-cmd batch gets 0 retries (2 attempts).
	getAttempts.Store(0)
	pipe = rdb.Pipeline()
	pipe.Get(ctx, "a")
	pipe.Get(ctx, "b")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("throttled 2-cmd pipeline attempts = %d, want 2 (0 retries)", got)
	}

	// 4. Replenish with two 100-cmd pipelines whose FIRST command returns redis.Nil.
	// Every Nil and OK reply must count individually (200 * 0.01 = 2 tokens).
	failMode.Store(false)
	for batch := 0; batch < 2; batch++ {
		pipe = rdb.Pipeline()
		pipe.Get(ctx, "miss")
		for i := 1; i < 100; i++ {
			pipe.Get(ctx, "hit")
		}
		_, err := pipe.Exec(ctx)
		if err != Nil {
			t.Fatalf("expected pipeline first error redis.Nil, got %v", err)
		}
	}

	// 5. With 2 tokens replenished, a 2-cmd failing pipeline can retry once again (4 attempts).
	failMode.Store(true)
	getAttempts.Store(0)
	pipe = rdb.Pipeline()
	pipe.Get(ctx, "a")
	pipe.Get(ctx, "b")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 4 {
		t.Fatalf("replenished 2-cmd pipeline attempts = %d, want 4", got)
	}
}

func TestClusterPipelineRetryBudgetChargesPerCommand(t *testing.T) {
	ctx := context.Background()
	const node1Addr = "127.0.0.1:17011"
	var getAttempts atomic.Int64

	cc := NewClusterClient(&ClusterOptions{
		Addrs:           []string{node1Addr},
		Protocol:        2,
		MaxRedirects:    3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		ClusterSlots: func(ctx context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{
				{
					Start: 0,
					End:   16383,
					Nodes: []ClusterNode{{Addr: node1Addr}},
				},
			}, nil
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					return "-LOADING Redis is loading the dataset in memory\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer cc.Close()

	// 3-command batch cannot be replayed with only 1 token (3 attempts, not 6).
	pipe := cc.Pipeline()
	pipe.Get(ctx, "{k}1")
	pipe.Get(ctx, "{k}2")
	pipe.Get(ctx, "{k}3")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 3 {
		t.Fatalf("cluster 3-cmd pipeline attempts = %d, want 3 (0 retries when batch > MaxTokens)", got)
	}

	// 1-command batch uses the 1 token and retries once (2 attempts).
	getAttempts.Store(0)
	pipe = cc.Pipeline()
	pipe.Get(ctx, "{k}1")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("cluster 1-cmd pipeline attempts = %d, want 2 (1 initial + 1 retry)", got)
	}
}

func TestClusterTxPipelineRetryBudget(t *testing.T) {
	ctx := context.Background()
	const (
		node1Addr = "127.0.0.1:17021"
		node2Addr = "127.0.0.1:17022"
	)

	var node1Execs atomic.Int64
	var node2Execs atomic.Int64
	var mode atomic.Int32 // 0=TRYAGAIN, 1=MOVED

	cc := NewClusterClient(&ClusterOptions{
		Addrs:           []string{node1Addr},
		Protocol:        2,
		MaxRedirects:    3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		ClusterSlots: func(ctx context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{
				{
					Start: 0,
					End:   16383,
					Nodes: []ClusterNode{{Addr: node1Addr}},
				},
			}, nil
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "multi" {
					return "+OK\r\n"
				}
				if cmdName == "get" {
					if addr == node1Addr {
						switch mode.Load() {
						case 0:
							return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
						case 1:
							return fmt.Sprintf("-MOVED 0 %s\r\n", node2Addr)
						}
					}
					return "+QUEUED\r\n"
				}
				if cmdName == "exec" {
					if addr == node1Addr {
						node1Execs.Add(1)
						return "-EXECABORT Transaction discarded because of previous errors.\r\n"
					}
					node2Execs.Add(1)
					return "*1\r\n$5\r\nhello\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer cc.Close()

	// 1. First 1-cmd TxPipeline consumes the single burst token -> 2 execs.
	mode.Store(0)
	pipe := cc.TxPipeline()
	pipe.Get(ctx, "foo")
	_, err := pipe.Exec(ctx)
	if err == nil || !strings.Contains(err.Error(), "TRYAGAIN") {
		t.Fatalf("expected TRYAGAIN error, got %v", err)
	}
	if got := node1Execs.Load(); got != 2 {
		t.Fatalf("first cluster TxPipeline attempts = %d, want 2", got)
	}

	// 2. Bucket is now empty -> throttled to 1 attempt (0 retries).
	node1Execs.Store(0)
	pipe = cc.TxPipeline()
	pipe.Get(ctx, "foo")
	_, err = pipe.Exec(ctx)
	if err == nil || !strings.Contains(err.Error(), "TRYAGAIN") {
		t.Fatalf("expected TRYAGAIN error, got %v", err)
	}
	if got := node1Execs.Load(); got != 1 {
		t.Fatalf("throttled cluster TxPipeline attempts = %d, want 1", got)
	}

	// 3. With 0 tokens left, MOVED redirect on TxPipeline MUST still succeed.
	mode.Store(1)
	node1Execs.Store(0)
	node2Execs.Store(0)
	pipe = cc.TxPipeline()
	getCmd := pipe.Get(ctx, "foo")
	_, err = pipe.Exec(ctx)
	if err != nil {
		t.Fatalf("expected TxPipeline MOVED to bypass retry budget, got %v", err)
	}
	if getCmd.Val() != "hello" {
		t.Fatalf("TxPipeline MOVED val = %q, want %q", getCmd.Val(), "hello")
	}
	if node1Execs.Load() != 1 || node2Execs.Load() != 1 {
		t.Fatalf("TxPipeline MOVED execs: node1=%d node2=%d, want 1 and 1", node1Execs.Load(), node2Execs.Load())
	}
}

func TestClientFullDuplexRetryBudget(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64
	var failMode atomic.Bool

	rdb := NewClient(&Options{
		Addr:            "127.0.0.1:6379",
		Protocol:        2,
		MaxRetries:      1,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		AutoPipelineOptions: &AutoPipelineOptions{
			FullDuplex: true,
		},
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.01, // 100 successes -> 1 token
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					if failMode.Load() {
						return "-LOADING Redis is loading the dataset in memory\r\n"
					}
					return "$2\r\nok\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer rdb.Close()

	ap, err := rdb.AutoPipeline()
	if err != nil {
		t.Fatalf("AutoPipeline() failed: %v", err)
	}

	// 1. First failing command consumes the 1 burst token: 1 FD attempt + 1 diverted retry = 2.
	failMode.Store(true)
	getAttempts.Store(0)
	if err := ap.Get(ctx, "k").Err(); err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("first FD failing command attempts = %d, want 2", got)
	}

	// 2. Bucket is empty with MaxRetries=1: must NOT divert to normal conn (1 attempt only).
	getAttempts.Store(0)
	if err := ap.Get(ctx, "k").Err(); err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("throttled FD failing command attempts = %d, want 1 (0 retries)", got)
	}

	// 3. 100 successful FD commands replenish 1 token.
	failMode.Store(false)
	for i := 0; i < 100; i++ {
		if err := ap.Get(ctx, "k").Err(); err != nil {
			t.Fatalf("unexpected error on FD success %d: %v", i, err)
		}
	}

	// 4. Next failing command gets 1 retry again (2 attempts).
	failMode.Store(true)
	getAttempts.Store(0)
	if err := ap.Get(ctx, "k").Err(); err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("replenished FD failing command attempts = %d, want 2", got)
	}
}

func TestFDPartitionByRetryBudget(t *testing.T) {
	b := newRetryBudget(&RetryBudgetConfig{Ratio: 0.001, MaxTokens: 1})
	carry := []fdReq{
		{sent: false}, // never reached the wire -> exempt
		{sent: true},  // consumes the single token
		{sent: true},  // throttled
		{sent: false}, // never reached the wire -> exempt
	}
	kept, throttled := fdPartitionByRetryBudget(carry, b)
	if len(kept) != 3 {
		t.Fatalf("kept = %d, want 3 (2 unsent + 1 budgeted)", len(kept))
	}
	if len(throttled) != 1 {
		t.Fatalf("throttled = %d, want 1", len(throttled))
	}
	if b.AllowRetry() {
		t.Fatal("expected bucket to be empty after reserving 1 sent command")
	}
}

type eofPipeConn struct {
	net.Conn
}

func (c eofPipeConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == io.ErrClosedPipe {
		return n, io.EOF
	}
	return n, err
}

func (c eofPipeConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	if err == io.ErrClosedPipe {
		return n, io.EOF
	}
	return n, err
}

func TestClientFullDuplexCarryReplayRetryBudget(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64

	rdb := NewClient(&Options{
		Addr:            "127.0.0.1:6379",
		Protocol:        2,
		MaxRetries:      1,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		AutoPipelineOptions: &AutoPipelineOptions{
			FullDuplex: true,
		},
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				br := bufio.NewReader(serverConn)
				for {
					line, err := br.ReadString('\n')
					if err != nil {
						return
					}
					line = strings.TrimRight(line, "\r\n")
					var n int
					if _, err := fmt.Sscanf(line, "*%d", &n); err != nil || n <= 0 {
						return
					}
					args := make([]string, 0, n)
					for i := 0; i < n; i++ {
						hdr, err := br.ReadString('\n')
						if err != nil {
							return
						}
						var l int
						if _, err := fmt.Sscanf(strings.TrimRight(hdr, "\r\n"), "$%d", &l); err != nil {
							return
						}
						buf := make([]byte, l+2)
						if _, err := io.ReadFull(br, buf); err != nil {
							return
						}
						args = append(args, string(buf[:l]))
					}
					cmdName := strings.ToLower(args[0])
					if cmdName == "hello" {
						_, _ = serverConn.Write([]byte("*0\r\n"))
						continue
					}
					if cmdName == "get" {
						getAttempts.Add(1)
						// Drop connection immediately after reading GET to trigger EOF -> fdConnErr carry replay.
						return
					}
					_, _ = serverConn.Write([]byte("+OK\r\n"))
				}
			}()
			return eofPipeConn{clientConn}, nil
		},
	})
	defer rdb.Close()

	ap, err := rdb.AutoPipeline()
	if err != nil {
		t.Fatalf("AutoPipeline() failed: %v", err)
	}

	// 1. First EOF-dropped command consumes the 1 burst token -> replayed once (2 attempts).
	getAttempts.Store(0)
	err = ap.Get(ctx, "k").Err()
	if err == nil {
		t.Fatal("expected EOF error")
	}
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("first FD carry replay attempts = %d, want 2 (err=%v)", got, err)
	}

	// 2. Bucket is now empty -> second EOF-dropped command must NOT be replayed (1 attempt only).
	getAttempts.Store(0)
	if err := ap.Get(ctx, "k").Err(); err == nil {
		t.Fatal("expected EOF error")
	}
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("throttled FD carry replay attempts = %d, want 1 (0 retries)", got)
	}
}

func TestClientFullDuplexPipelineRetryBudget(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64

	rdb := NewClient(&Options{
		Addr:            "127.0.0.1:6379",
		Protocol:        2,
		MaxRetries:      1,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		AutoPipelineOptions: &AutoPipelineOptions{
			FullDuplex: true,
		},
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					return "-LOADING Redis is loading the dataset in memory\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer rdb.Close()

	ap, err := rdb.AutoPipeline()
	if err != nil {
		t.Fatalf("AutoPipeline() failed: %v", err)
	}

	// 1. 2-cmd FD pipeline exceeds MaxTokens=1: must not replay (2 attempts, not 4).
	getAttempts.Store(0)
	pipe := ap.Pipeline()
	pipe.Get(ctx, "a")
	pipe.Get(ctx, "b")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("2-cmd FD pipeline attempts = %d, want 2 (0 retries)", got)
	}

	// 2. 1-cmd FD pipeline consumes the 1 token and replays once (2 attempts).
	getAttempts.Store(0)
	pipe = ap.Pipeline()
	pipe.Get(ctx, "a")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("1-cmd FD pipeline attempts = %d, want 2 (1 initial + 1 retry)", got)
	}

	// 3. Bucket is empty -> next 1-cmd FD pipeline must NOT replay (1 attempt only).
	getAttempts.Store(0)
	pipe = ap.Pipeline()
	pipe.Get(ctx, "a")
	_, _ = pipe.Exec(ctx)
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("throttled 1-cmd FD pipeline attempts = %d, want 1 (0 retries)", got)
	}
}

func TestRingPipelineReplenishesRetryBudget(t *testing.T) {
	ctx := context.Background()
	var getAttempts atomic.Int64
	var failMode atomic.Bool

	ring := NewRing(&RingOptions{
		Addrs:           map[string]string{"s1": "127.0.0.1:17031"},
		Protocol:        2,
		MaxRetries:      3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.01, // 100 commands -> 1 token
			MaxTokens: 1,
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "get" {
					getAttempts.Add(1)
					if failMode.Load() {
						return "-LOADING Redis is loading the dataset in memory\r\n"
					}
					if len(args) > 1 && args[1] == "miss" {
						return "$-1\r\n"
					}
					return "$2\r\nok\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer ring.Close()

	// 1. Exhaust the single burst token on Ring.Get.
	failMode.Store(true)
	getAttempts.Store(0)
	_ = ring.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("first Ring.Get attempts = %d, want 2", got)
	}

	// 2. Bucket empty -> throttled to 1 attempt.
	getAttempts.Store(0)
	_ = ring.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 1 {
		t.Fatalf("throttled Ring.Get attempts = %d, want 1", got)
	}

	// 3. Replenish via 100-cmd Ring.Pipeline (first is redis.Nil).
	failMode.Store(false)
	pipe := ring.Pipeline()
	pipe.Get(ctx, "miss")
	for i := 1; i < 100; i++ {
		pipe.Get(ctx, "hit")
	}
	_, err := pipe.Exec(ctx)
	if err != Nil {
		t.Fatalf("expected Ring.Pipeline first error redis.Nil, got %v", err)
	}

	// 4. Budget replenished -> Ring.Get can retry once again (2 attempts).
	failMode.Store(true)
	getAttempts.Store(0)
	_ = ring.Get(ctx, "k").Err()
	if got := getAttempts.Load(); got != 2 {
		t.Fatalf("replenished Ring.Get attempts = %d, want 2", got)
	}
}

func TestClusterWatchRetryBudget(t *testing.T) {
	ctx := context.Background()
	const (
		node1Addr = "127.0.0.1:17041"
		node2Addr = "127.0.0.1:17042"
	)

	var node1Watches atomic.Int64
	var node2Watches atomic.Int64
	var mode atomic.Int32 // 0=LOADING, 1=MOVED

	cc := NewClusterClient(&ClusterOptions{
		Addrs:           []string{node1Addr},
		Protocol:        2,
		MaxRedirects:    3,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		DisableIdentity: true,
		RetryBudget: &RetryBudgetConfig{
			Ratio:     0.001,
			MaxTokens: 1,
		},
		ClusterSlots: func(ctx context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{
				{
					Start: 0,
					End:   16383,
					Nodes: []ClusterNode{{Addr: node1Addr}},
				},
			}, nil
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return startFakeRESPConn(func(cmdName string, args []string) string {
				if cmdName == "hello" {
					return "*0\r\n"
				}
				if cmdName == "watch" {
					if addr == node1Addr {
						node1Watches.Add(1)
						if mode.Load() == 0 {
							return "-LOADING Redis is loading the dataset in memory\r\n"
						}
						return fmt.Sprintf("-MOVED 0 %s\r\n", node2Addr)
					}
					node2Watches.Add(1)
					return "+OK\r\n"
				}
				return "+OK\r\n"
			}), nil
		},
	})
	defer cc.Close()

	// 1. First Watch LOADING consumes the 1 burst token -> 2 attempts.
	mode.Store(0)
	err := cc.Watch(ctx, func(tx *Tx) error { return nil }, "foo")
	if err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := node1Watches.Load(); got != 2 {
		t.Fatalf("first cluster Watch attempts = %d, want 2", got)
	}

	// 2. Bucket is empty -> second Watch LOADING is throttled to 1 attempt.
	node1Watches.Store(0)
	err = cc.Watch(ctx, func(tx *Tx) error { return nil }, "foo")
	if err == nil || !strings.Contains(err.Error(), "LOADING") {
		t.Fatalf("expected LOADING error, got %v", err)
	}
	if got := node1Watches.Load(); got != 1 {
		t.Fatalf("throttled cluster Watch attempts = %d, want 1", got)
	}

	// 3. Even with 0 tokens left, MOVED redirect on Watch MUST still succeed.
	mode.Store(1)
	node1Watches.Store(0)
	node2Watches.Store(0)
	if err := cc.Watch(ctx, func(tx *Tx) error { return nil }, "foo"); err != nil {
		t.Fatalf("expected cluster Watch MOVED to bypass retry budget, got %v", err)
	}
	if node1Watches.Load() != 1 || node2Watches.Load() != 1 {
		t.Fatalf("cluster Watch MOVED counts: node1=%d node2=%d, want 1 and 1", node1Watches.Load(), node2Watches.Load())
	}
}
