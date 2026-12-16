package pubsub

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/pool"
)

// handle is one subscriber's view of the manager's shared connection.
type handle struct {
	m *NodeManager

	// Names this handle is subscribed to, one set per namespace.
	channels  map[string]struct{}
	patterns  map[string]struct{}
	schannels map[string]struct{}

	// confirmed holds the names whose subscribe confirmation the handle
	// was delivered, with no unsubscribe confirmation since.
	// Guarded by m.mu.
	confirmed map[confirmKey]struct{}
	// nConfirmed and nConfirmedShard count the confirmed channels and
	// patterns, and shard channels (Redis counts the two apart).
	// Guarded by m.mu.
	nConfirmed, nConfirmedShard int

	// closing is set while Close detaches the handle: the confirmations
	// its own unsubscribes would produce are not delivered, so nothing
	// stale is left on events for a Receive after Close to return.
	closing bool

	// events is closed by closeLocked, or by the forwarder when one is
	// running (see backlog); done unblocks a pump or forwarder parked on
	// an abandoned consumer channel.
	events chan any
	done   chan struct{}

	// backlog holds the events that did not fit in events, in arrival
	// order. The shared read loop therefore never blocks on a slow
	// handle, and it never drops a confirmation, pong or error. While
	// the backlog is not empty, a forwarder goroutine moves it into
	// events, and every new event is appended to it. Only messages
	// count against backlogLimit, which is a number of bytes. A message
	// that would push the backlog past the limit is dropped. qmu guards
	// the backlog fields and qclosed.
	qmu          sync.Mutex
	backlog      []any
	backlogBytes int
	backlogLimit int
	forwarding   bool
	qclosed      bool

	// batched holds the handle's share of the listen goroutine's
	// current batch (see NodeManager.batch); listen goroutine only.
	batched []*Message

	// The lazily started consumer view over events. pmu guards only
	// these fields (pump, msgCh, allCh); it is never held together
	// with the manager's pmu.
	pmu   sync.Mutex
	pump  pumpMode
	msgCh chan *Message
	allCh chan any

	// dropLog paces the slow-subscriber drop line: one per LogInterval,
	// the drops in between counted on it.
	dropLog internal.Logging
	// drops is shared with the composite subscriber for cluster parts.
	drops *atomic.Uint64

	closed bool
}

func (h *handle) Events() <-chan any {
	return h.events
}

func (h *handle) Dropped() uint64 { return h.drops.Load() }

// Channel returns a Go channel for concurrently receiving messages,
// created on the first call and closed together with the handle.
// The buffer size and send timeout options apply to this channel
// only; the connection options apply client-wide. Options run before
// h.mu is taken (h.mu and the manager's mu never nest). It cannot be
// combined with ChannelWithSubscriptions.
func (h *handle) Channel(opt ...ChannelOption) <-chan *Message {
	size, sendTimeout := h.m.consumerSettings()
	cc := newChannelConfig(h, size, sendTimeout, opt)

	h.pmu.Lock()
	defer h.pmu.Unlock()

	switch h.pump {
	case pumpAll:
		internal.Logger.Printf(context.Background(),
			"redis: Channel can't be called after ChannelWithSubscriptions")
		ch := make(chan *Message)
		close(ch)
		return ch
	case pumpNone:
		h.pump = pumpMessages
		h.msgCh = make(chan *Message, cc.size)
		go h.pumpMessages(cc.sendTimeout)
	}
	return h.msgCh
}

// ChannelWithSubscriptions is like Channel, but the returned channel
// also carries *Subscription confirmations (useful to observe
// resubscriptions after a reconnect; pongs and error replies are
// filtered out), so its element type is any. It cannot be used together
// with Channel. Options apply as for Channel.
func (h *handle) ChannelWithSubscriptions(opt ...ChannelOption) <-chan any {
	size, sendTimeout := h.m.consumerSettings()
	cc := newChannelConfig(h, size, sendTimeout, opt)

	h.pmu.Lock()
	defer h.pmu.Unlock()

	switch h.pump {
	case pumpMessages:
		internal.Logger.Printf(context.Background(),
			"redis: ChannelWithSubscriptions can't be called after Channel")
		ch := make(chan any)
		close(ch)
		return ch
	case pumpNone:
		h.pump = pumpAll
		h.allCh = make(chan any, cc.size)
		go h.pumpAll(cc.sendTimeout)
	}
	return h.allCh
}

func (h *handle) pumpMessages(sendTimeout time.Duration) {
	pump(h.events, h.done, h.msgCh, sendTimeout, h.m.cfg.LogInterval, h.drops, messageFilter)
}

func (h *handle) pumpAll(sendTimeout time.Duration) {
	pump(h.events, h.done, h.allCh, sendTimeout, h.m.cfg.LogInterval, h.drops, allEventsFilter)
}

// UpdatePingTimeout sets the manager-wide health-check ping timeout.
func (h *handle) UpdatePingTimeout(newTimeout time.Duration) {
	h.m.updatePingTimeout(newTimeout)
}

// UpdateHealthCheckInterval sets the manager-wide health-check
// interval, applied immediately; a positive value revives a disabled
// check and <= 0 disables a running one.
func (h *handle) UpdateHealthCheckInterval(newInterval time.Duration) {
	h.m.updateHealthCheckInterval(newInterval)
}

// UpdateReconnectTimeout sets the manager-wide timeout for each dial
// attempt of the shared connection.
func (h *handle) UpdateReconnectTimeout(newTimeout time.Duration) {
	h.m.updateReconnectTimeout(newTimeout)
}

// deliverLocked sends an event into the handle's events channel
// without blocking. An event that does not fit goes to the backlog.
// Callers must hold the manager lock.
func (h *handle) deliverLocked(ev any) {
	if h.closed {
		return
	}
	h.qmu.Lock()
	defer h.qmu.Unlock()
	if !h.forwarding {
		select {
		case h.events <- ev:
			return
		default:
		}
	}
	if msg, ok := ev.(*Message); ok {
		size := messageSize(msg)
		if h.backlogBytes+size > h.backlogLimit {
			h.drops.Add(1)
			h.dropLog.Printf(context.Background(),
				"redis: pubsub: dropped a message to a slow subscriber (%d bytes queued)",
				h.backlogBytes)
			return
		}
		h.backlogBytes += size
	}
	h.backlog = append(h.backlog, ev)
	if !h.forwarding {
		h.forwarding = true
		go h.forward()
	}
}

// forward moves the backlog into events, in order, and exits once the
// backlog is empty. After the handle closed it drops the backlog and
// closes events itself, so no send can race with the close.
func (h *handle) forward() {
	for {
		h.qmu.Lock()
		if h.qclosed || len(h.backlog) == 0 {
			h.forwarding = false
			h.backlog, h.backlogBytes = nil, 0
			if h.qclosed {
				close(h.events)
			}
			h.qmu.Unlock()
			return
		}
		ev := h.backlog[0]
		h.qmu.Unlock()

		select {
		case h.events <- ev:
		case <-h.done:
			continue // closed: the next pass closes events
		}

		h.qmu.Lock()
		h.backlog[0] = nil // don't pin the delivered event
		h.backlog = h.backlog[1:]
		if msg, ok := ev.(*Message); ok {
			h.backlogBytes -= messageSize(msg)
		}
		h.qmu.Unlock()
	}
}

// messageSize approximates the memory a queued message holds.
func messageSize(msg *Message) int {
	n := 64 + len(msg.Channel) + len(msg.Pattern) + len(msg.Payload)
	for _, p := range msg.PayloadSlice {
		n += 16 + len(p)
	}
	return n
}

// confirmKey is a confirmed name in its namespace.
type confirmKey struct {
	shard, pattern bool
	name           string
}

func confirmKeyFor(kind, name string) confirmKey {
	switch kind {
	case "psubscribe", "punsubscribe":
		return confirmKey{pattern: true, name: name}
	case "ssubscribe", "sunsubscribe":
		return confirmKey{shard: true, name: name}
	}
	return confirmKey{name: name}
}

// deliverSubscriptionLocked delivers to the handle its own copy of a
// subscription confirmation. Handles are independent consumers, and a
// broadcast fan-out must not share one mutable value across them.
// Callers must hold the manager's write lock.
func (h *handle) deliverSubscriptionLocked(sub *Subscription) {
	if h.closing {
		return
	}
	// The empty name is a valid channel or pattern, so it is tracked like
	// any other; a bare unsubscribe reply (no name, sent only when the
	// handle owns nothing) finds nothing to remove.
	key := confirmKeyFor(sub.Kind, sub.Channel)
	_, had := h.confirmed[key]
	switch sub.Kind {
	case "subscribe", "psubscribe", "ssubscribe":
		if !had {
			h.confirmed[key] = struct{}{}
			h.countConfirmed(key, 1)
		}
	default:
		if had {
			delete(h.confirmed, key)
			h.countConfirmed(key, -1)
		}
	}
	c := *sub
	c.Count = h.nConfirmed
	if key.shard {
		c.Count = h.nConfirmedShard
	}
	h.deliverLocked(&c)
}

func (h *handle) countConfirmed(key confirmKey, delta int) {
	if key.shard {
		h.nConfirmedShard += delta
	} else {
		h.nConfirmed += delta
	}
}

func (h *handle) Subscribe(ctx context.Context, channels ...string) error {
	return h.m.handleSubscribe(ctx, h, "subscribe", channels...)
}

func (h *handle) PSubscribe(ctx context.Context, patterns ...string) error {
	return h.m.handleSubscribe(ctx, h, "psubscribe", patterns...)
}

func (h *handle) SSubscribe(ctx context.Context, schannels ...string) error {
	return h.m.handleSubscribe(ctx, h, "ssubscribe", schannels...)
}

// Unsubscribe removes the handle's subscription to the given channels,
// or to all of them if none are given; UNSUBSCRIBE is sent only for
// channels no other handle owns.
func (h *handle) Unsubscribe(ctx context.Context, channels ...string) error {
	return h.m.handleUnsubscribe(ctx, h, "unsubscribe", channels...)
}

// PUnsubscribe removes the handle's subscription to the given patterns,
// or to all of them if none are given (see Unsubscribe).
func (h *handle) PUnsubscribe(ctx context.Context, patterns ...string) error {
	return h.m.handleUnsubscribe(ctx, h, "punsubscribe", patterns...)
}

// SUnsubscribe removes the handle's subscription to the given shard
// channels, or to all of them if none are given (see Unsubscribe).
func (h *handle) SUnsubscribe(ctx context.Context, channels ...string) error {
	return h.m.handleUnsubscribe(ctx, h, "sunsubscribe", channels...)
}

// Subscriptions returns the names the handle is currently subscribed
// to, one slice per namespace.
func (h *handle) Subscriptions() (channels, patterns, schannels []string) {
	h.m.mu.RLock()
	defer h.m.mu.RUnlock()
	return slices.Collect(maps.Keys(h.channels)),
		slices.Collect(maps.Keys(h.patterns)),
		slices.Collect(maps.Keys(h.schannels))
}

// Ping writes a PING on the shared connection; the pong surfaces on
// this handle's Events (see NodeManager.replyQueue).
func (h *handle) Ping(ctx context.Context, payload ...string) error {
	return h.m.ping(ctx, h, false, payload...)
}

// PingSilent writes a PING without marking the handle as awaiting the
// reply, so the pong never surfaces on this handle's Events. The handle
// still gates the write: a closed one must not dial.
func (h *handle) PingSilent(ctx context.Context, payload ...string) error {
	return h.m.ping(ctx, h, true, payload...)
}

// ClientSetName names the shared connection; the +OK reply surfaces on
// this handle's Events as a pong.
func (h *handle) ClientSetName(ctx context.Context, name string) error {
	return h.m.clientSetName(ctx, h, name)
}

func (h *handle) DeliverError(err error) {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	h.deliverLocked(err)
}

// Close unsubscribes the handle from everything and ends its delivery
// stream. Subsequent calls return pool.ErrClosed, except after the
// manager itself closed (closing a subscriber of a closed client is a
// nil no-op).
func (h *handle) Close() error {
	// One hold of the manager lock throughout, the unsubscribe writes
	// included, keeps a racing Subscribe from landing on the dying
	// handle. A closed manager's teardown closed every handle already,
	// which the check below reports.
	h.m.mu.Lock()
	defer h.m.mu.Unlock()

	if h.closed {
		select {
		case <-h.m.done:
			return nil
		default:
			return pool.ErrClosed
		}
	}

	// Nothing the detach produces is delivered: the confirmations would
	// sit on events for a Receive after Close to return instead of
	// reporting the handle closed.
	h.closing = true
	err := h.m.handleUnsubscribeLocked(h, "unsubscribe")
	if perr := h.m.handleUnsubscribeLocked(h, "punsubscribe"); err == nil {
		err = perr
	}
	if serr := h.m.handleUnsubscribeLocked(h, "sunsubscribe"); err == nil {
		err = serr
	}

	h.closeLocked()
	return err
}

// closeLocked ends the handle's delivery stream (closing events also
// terminates the consumer pump) and its ownership: a closed handle owns
// nothing, whichever path closed it - Close detached every name before
// getting here, the manager's teardown has not. Callers must hold the
// manager lock, so no delivery can race with the close; no-op if
// already closed.
func (h *handle) closeLocked() {
	if h.closed {
		return
	}
	h.closed = true
	delete(h.m.handles, h)
	clear(h.channels)
	clear(h.patterns)
	clear(h.schannels)
	clear(h.confirmed)
	h.m.forgetLeavingLocked(h)
	// Nil (don't remove) the handle's pong waits: each entry must still
	// consume its reply or attribution desyncs for every later waiter.
	for i := range h.m.replyQueue {
		if h.m.replyQueue[i].h == h {
			h.m.replyQueue[i].h = nil
		}
	}
	// A running forwarder closes events itself (see forward).
	h.qmu.Lock()
	h.qclosed = true
	if !h.forwarding {
		close(h.events)
	}
	h.qmu.Unlock()
	close(h.done)
}
