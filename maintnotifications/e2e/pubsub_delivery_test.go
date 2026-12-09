package e2e

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/internal/util"
)

// The same subscriber reads from registration until cleanup. Only the publisher
// changes phases. Attribute a publish spanning cutover to the fault window.
type deliveryRun struct {
	ledger            util.PubSubDeliveryLedger
	publish           func(context.Context, string, interface{}) *redis.IntCmd
	channels          []string
	cancel            context.CancelFunc
	wg                sync.WaitGroup
	stopLoad          func()
	closeSubscription func()
}

// Wait for Redis to observe the subscription change independently of message delivery.
func waitForSubscriberCount(t *testing.T, ctx context.Context, client redis.PubSubCmdable, timeout time.Duration, want int64, channels ...string) {
	t.Helper()
	standaloneEventually(t, timeout, fmt.Sprintf("%d subscribers on each of %v", want, channels), func() bool {
		counts, err := client.PubSubNumSub(ctx, channels...).Result()
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if count, ok := counts[ch]; !ok || count != want {
				return false
			}
		}
		return true
	})
}

func measureSubscription(t *testing.T, ctx context.Context, ps *redis.PubSub, kind string, channels []string, publish func(context.Context, string, interface{}) *redis.IntCmd) *deliveryRun {
	t.Helper()
	read, cancel := context.WithCancel(ctx)
	r := &deliveryRun{publish: publish, channels: channels, cancel: cancel}
	r.closeSubscription = func() { _ = ps.Close() }
	t.Cleanup(r.stop)
	ready, done := context.WithTimeout(ctx, 15*time.Second)
	defer done()
	pending := slices.Clone(channels)
	for len(pending) > 0 {
		ev, err := ps.Receive(ready)
		if err != nil {
			t.Fatalf("waiting for %s %v: %v", kind, pending, err)
		}
		ack, ok := ev.(*redis.Subscription)
		if !ok || ack.Kind != kind {
			t.Fatalf("unexpected subscribe event %#v", ev)
		}
		idx := slices.Index(pending, ack.Channel)
		if idx < 0 {
			t.Fatalf("unexpected subscription %+v", ack)
		}
		pending = slices.Delete(pending, idx, idx+1)
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		msgs := ps.Channel()
		for {
			select {
			case <-read.Done():
				return
			case m, ok := <-msgs:
				if !ok {
					return
				}
				r.ledger.Receive(m.Channel, m.Payload)
			}
		}
	}()
	r.verify(t, ctx, "before")
	return r
}

func (r *deliveryRun) batch(ctx context.Context, phase string) {
	for _, ch := range r.channels {
		if ctx.Err() != nil {
			return
		}
		id := r.ledger.Attempt(phase, ch)
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		count, err := r.publish(pctx, ch, id).Result()
		cancel()
		r.ledger.Result(id, count, err)
	}
}

func (r *deliveryRun) verify(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	r.batch(ctx, phase)
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		report := r.ledger.Report(phase)
		if report.Attempts == len(r.channels) && report.Complete() {
			t.Logf("%s: %+v; publications: %v", phase, report, r.ledger.Trace(phase))
			return
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("%s delivery: %+v", phase, report)
		case <-ctx.Done():
			t.Fatalf("%s delivery: %+v: %v", phase, report, ctx.Err())
		}
	}
}

func (r *deliveryRun) startLoad(ctx context.Context) {
	load, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	// Ensure the action has an active workload even for instant mock faults.
	r.batch(ctx, "during")
	go func() {
		defer close(done)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-load.Done():
				return
			case <-ticker.C:
				r.batch(load, "during")
			}
		}
	}()
	r.stopLoad = func() { cancel(); <-done }
}

func (r *deliveryRun) finish(t *testing.T, ctx context.Context) {
	t.Helper()
	r.endLoad()
	defer func() {
		t.Logf("fault window: %+v", r.ledger.Report("during"))
		if debugE2E() {
			t.Logf("fault window publications: %v", r.ledger.Trace("during"))
		}
	}()
	r.verify(t, ctx, "after")
	// An ordered second publish on every channel drains any trailing duplicates.
	r.verify(t, ctx, "fence")
	for _, phase := range []string{"before", "after"} {
		if s := r.ledger.Report(phase); !s.Complete() {
			t.Errorf("%s: %+v", phase, s)
		}
	}
}

func (r *deliveryRun) endLoad() {
	if r.stopLoad != nil {
		r.stopLoad()
		r.stopLoad = nil
	}
}
func (r *deliveryRun) stop() {
	if r != nil {
		r.endLoad()
		r.cancel()
		r.wg.Wait()
		if r.closeSubscription != nil {
			r.closeSubscription()
			r.closeSubscription = nil
		}
	}
}

func startPubSubConnections(ctx context.Context, t *testing.T, client redis.UniversalClient) *deliveryRun {
	t.Helper()
	c, ok := client.(*redis.ClusterClient)
	if !ok {
		return nil
	}
	var channels []string
	for slot := 0; slot < 16384; slot += 1001 {
		channels = append(channels, fmt.Sprintf("delivery-%d-%s", time.Now().UnixNano(), slotKeys[slot]))
	}
	return measureSubscription(t, ctx, c.SSubscribe(ctx, channels...), "ssubscribe", channels, c.SPublish)
}
