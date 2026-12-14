package pubsub

import (
	"context"

	"github.com/redis/go-redis/v9/internal/pool"
)

// PubSubAck tracks one SubscribeWithAck call. Multiple goroutines may
// wait on the same receipt. The manager publishes err by closing done.
type PubSubAck struct {
	done      chan struct{}
	err       error
	remaining int
}

// Done closes when all requested channels are confirmed or the call fails.
func (a *PubSubAck) Done() <-chan struct{} { return a.done }

// Wait returns the subscription result. Canceling ctx ends only this wait.
func (a *PubSubAck) Wait(ctx context.Context) error {
	// A caller collecting an already settled receipt gets its result even
	// when the wait context has since expired.
	select {
	case <-a.done:
		return a.err
	default:
	}
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ordinary ledger entries have no receipt. One tracked call can span
// several commands when a previously rejected name is sent separately.
// The first error settles the entire receipt. Callers hold the manager lock.
func (a *PubSubAck) resolveLocked(err error) {
	if a == nil || a.remaining == 0 {
		return
	}
	a.remaining--
	if err == nil && a.remaining > 0 {
		return
	}
	a.remaining = 0
	a.err = err
	close(a.done)
}

func (h *handle) SubscribeWithAck(ctx context.Context, channels ...string) (*PubSubAck, error) {
	if len(channels) == 0 {
		return nil, ErrNoChannels
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m := h.m
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closedLocked() || h.closed {
		return nil, pool.ErrClosed
	}

	// Connect before registering so the first dial cannot fold this call
	// into a broadcast replay. Only a targeted write owns the receipt.
	if _, err := m.connectLocked(ctx); err != nil {
		return nil, err
	}
	if err := m.stillOpenLocked(h); err != nil {
		return nil, err
	}
	h.registerChannelsLocked(channels)
	ack := &PubSubAck{done: make(chan struct{}), remaining: len(channels)}
	cmds := m.prepareSubscribeLocked("subscribe", replyWaiter{h: h, ack: ack}, channels)
	if err := m.writeLocked(socketCtx, m.conn.Load(), cmds); err != nil {
		return nil, err
	}
	return ack, nil
}
