package redis

import (
	"math"
	"sync/atomic"
)

const (
	// retryBudgetScale scales token counts into fixed-point int64 units so
	// ratios down to 1e-9 (e.g. 0.001 for 1/1000) can be tracked with atomic
	// integer arithmetic without floating-point locking.
	retryBudgetScale int64 = 1_000_000_000

	defaultRetryBudgetMaxTokens = 10
	// Leave at least retryBudgetScale headroom below math.MaxInt64 so
	// cur + deposit never overflows int64 even at MaxTokens == maxRetryBudgetTokens.
	maxRetryBudgetTokens = (math.MaxInt64 - retryBudgetScale) / retryBudgetScale
)

// RetryBudgetConfig configures client-side retry throttling (a retry budget)
// to prevent retry storms when Redis is overloaded.
//
// The budget uses a token bucket: each successful command deposits Ratio tokens
// (up to MaxTokens), and each retryable failure consumes 1 token. When fewer
// than 1 token remains, retries are suppressed and the error is returned
// immediately.
//
// Internal protocol retries — such as Cluster MOVED/ASK redirects, READONLY or
// closed-pool topology reloads, pre-write closed-connection replays, and
// HIMPORT session re-prepares — are exempt and do not consume the budget.
type RetryBudgetConfig struct {
	// Ratio is the maximum fraction of successful requests that may be retried,
	// in (0, 1]. For example, 0.001 allows at most 1 retry per 1000 successful
	// requests (0.1%), and 0.1 allows at most 10%.
	// Values <= 0 (or NaN) disable the retry budget. Values > 1 are clamped to 1.
	Ratio float64

	// MaxTokens is the capacity (and initial fill) of the token bucket,
	// bounding the maximum burst of consecutive retries before steady-state
	// throttling kicks in.
	// Default is 10 when <= 0.
	MaxTokens int
}

func (c *RetryBudgetConfig) clone() *RetryBudgetConfig {
	if c == nil {
		return nil
	}
	cp := *c
	return &cp
}

type retryBudget struct {
	tokens    atomic.Int64
	maxScaled int64
	deposit   int64
}

func newRetryBudget(cfg *RetryBudgetConfig) *retryBudget {
	if cfg == nil || math.IsNaN(cfg.Ratio) || cfg.Ratio <= 0 {
		return nil
	}

	ratio := cfg.Ratio
	if ratio > 1 || math.IsInf(ratio, 1) {
		ratio = 1
	}

	deposit := int64(math.Round(ratio * float64(retryBudgetScale)))
	if deposit < 1 {
		deposit = 1
	}

	maxTokens := int64(cfg.MaxTokens)
	if maxTokens <= 0 {
		maxTokens = defaultRetryBudgetMaxTokens
	}
	if maxTokens > maxRetryBudgetTokens {
		maxTokens = maxRetryBudgetTokens
	}

	maxScaled := maxTokens * retryBudgetScale
	b := &retryBudget{
		maxScaled: maxScaled,
		deposit:   deposit,
	}
	b.tokens.Store(maxScaled)
	return b
}

// RecordSuccess deposits Ratio tokens into the bucket (up to MaxTokens).
// When the bucket is already full — the common healthy steady state — it
// returns after a single atomic load without any CAS contention.
func (b *retryBudget) RecordSuccess() {
	b.RecordSuccessN(1)
}

// RecordSuccessN deposits n*Ratio tokens into the bucket (up to MaxTokens).
func (b *retryBudget) RecordSuccessN(n int) {
	if b == nil || n <= 0 {
		return
	}
	if b.tokens.Load() >= b.maxScaled {
		return
	}
	var add int64
	if int64(n) >= b.maxScaled/b.deposit+1 {
		add = b.maxScaled
	} else {
		add = int64(n) * b.deposit
	}
	for {
		cur := b.tokens.Load()
		if cur >= b.maxScaled {
			return
		}
		var next int64
		if b.maxScaled-cur <= add {
			next = b.maxScaled
		} else {
			next = cur + add
		}
		if b.tokens.CompareAndSwap(cur, next) {
			return
		}
	}
}

// AllowRetry attempts to withdraw 1 token from the bucket. It returns true if
// the retry is permitted, or false if the retry budget is exhausted.
func (b *retryBudget) AllowRetry() bool {
	return b.AllowRetryN(1)
}

// AllowRetryN attempts to withdraw n tokens from the bucket (for retrying a
// batch of n commands). It returns true if all n tokens were reserved, or
// false without modifying the bucket if insufficient tokens remain.
func (b *retryBudget) AllowRetryN(n int) bool {
	if b == nil || n <= 0 {
		return true
	}
	if int64(n) > maxRetryBudgetTokens {
		return false
	}
	cost := int64(n) * retryBudgetScale
	if cost > b.maxScaled {
		return false
	}
	for {
		cur := b.tokens.Load()
		if cur < cost {
			return false
		}
		if b.tokens.CompareAndSwap(cur, cur-cost) {
			return true
		}
	}
}

func countPipelineSuccesses(cmds []Cmder) int {
	n := 0
	for _, cmd := range cmds {
		if err := cmd.rawErr(); err == nil || err == Nil {
			n++
		}
	}
	return n
}
