package redis

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/push"
)

// PubSub implements Pub/Sub commands as described in
// https://redis.io/docs/latest/develop/pubsub. Message receiving is NOT safe
// for concurrent use by multiple goroutines.
//
// PubSub automatically reconnects to Redis Server and resubscribes
// to the channels in case of network errors.
type PubSub struct {
	opt *Options
	// rec is the creating client's recorder; nil (a PubSub built without a
	// client) records to the global recorder. Read through recorder().
	rec otel.Recorder

	newConn   func(ctx context.Context, addr string, channels []string, onInit ...func(*pool.Conn)) (*pool.Conn, error)
	closeConn func(*pool.Conn) error
	// redirect, when set, makes the next newConn dial addr, the node that a
	// MOVED reply read from cn points to. It reports false if the caller must
	// not follow this redirect, and how long to wait first. attempt counts the
	// redirects since the last confirmed SSUBSCRIBE, from 0. Only ClusterClient
	// sets it. Called with mu held.
	redirect func(ctx context.Context, cn *pool.Conn, addr string, attempt int) (bool, time.Duration)

	mu        sync.Mutex
	cn        *pool.Conn
	channels  map[string]struct{}
	patterns  map[string]struct{}
	schannels map[string]struct{}
	// ssubs counts the SSUBSCRIBE commands per channel that ssubsCn has not
	// confirmed yet. It is kept only when redirect is set.
	ssubs   map[string]int
	ssubsCn *pool.Conn
	// redirects counts the MOVED replies since the last confirmed SSUBSCRIBE.
	redirects int

	closed bool
	exit   chan struct{}

	// stickyErr is set when PubSub is constructed in a failed state (e.g. Ring
	// shard lookup failure). Subsequent operations return this error instead of
	// panicking at construction time.
	stickyErr error

	cmd *Cmd

	chOnce sync.Once
	msgCh  *channel
	allCh  *channel

	// Push notification processor for handling generic push notifications
	pushProcessor push.NotificationProcessor
	// processorFor, when set, picks the push processor for a given connection
	// instead of pushProcessor. MultiDB sets it: the connections of one
	// PubSub may be owned by different member clients over its lifetime, and
	// a push must be handled by the processor of the member that owns the
	// connection it arrived on.
	processorFor func(*pool.Conn) push.NotificationProcessor

	// Cleanup callback for maintenanceNotifications upgrade tracking
	onClose func()

	// In-place re-authentication pending reply count (RESP3)
	authPending int

	// rotatedFrom is the connection that a RESP2 credentials rotation
	// replaced. It is unsubscribed and the reader drains it until the
	// rotationFence pong, then continues on c.cn. A reader that fails on it
	// also continues on c.cn instead of returning the error. It stays set,
	// with rotatedFromClosed, after the drain ends, so a read still blocked
	// on it is recognized.
	rotatedFrom       *pool.Conn
	rotationFence     string
	rotatedFromClosed bool
	rotationSeq       uint64
	rotationUnsubs    map[string]struct{}
	// rotatingTo is the connection a rotation is dialing. A re-auth for it
	// before the swap sets rotateAgain, so that rotation is not lost.
	rotatingTo  *pool.Conn
	rotateAgain bool
}

// rotationDrainTimeout bounds how long the replaced connection stays open
// when no reader drains it.
const rotationDrainTimeout = 30 * time.Second

func (c *PubSub) init() {
	c.exit = make(chan struct{})
}

func (c *PubSub) recorder() otel.Recorder {
	if c.rec == nil {
		return otel.Scoped(nil)
	}
	return c.rec
}

func (c *PubSub) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	channels := slices.Collect(maps.Keys(c.channels))
	channels = append(channels, slices.Collect(maps.Keys(c.patterns))...)
	channels = append(channels, slices.Collect(maps.Keys(c.schannels))...)
	return fmt.Sprintf("PubSub(%s)", strings.Join(channels, ", "))
}

func (c *PubSub) connWithLock(ctx context.Context) (*pool.Conn, error) {
	c.mu.Lock()
	cn, err := c.conn(ctx, nil)
	c.mu.Unlock()
	return cn, err
}

func (c *PubSub) conn(ctx context.Context, newChannels []string) (*pool.Conn, error) {
	if c.closed {
		return nil, pool.ErrClosed
	}
	if c.stickyErr != nil {
		return nil, c.stickyErr
	}
	if c.cn != nil {
		return c.cn, nil
	}

	if c.opt.Addr == "" {
		// TODO(maintenanceNotifications):
		// this is probably cluster client
		// c.newConn will ignore the addr argument
		// will be changed when we have maintenanceNotifications upgrades for cluster clients
		c.opt.Addr = internal.RedisNull
	}

	// Include c.schannels so reconnect-time routing of an SSubscribe-only
	// PubSub picks the slot owner (channels[0] in ClusterClient.pubSub()'s
	// newConn closure) instead of a random node. They come first, because any
	// node serves c.channels.
	// See https://github.com/redis/go-redis/issues/3806.
	// c.patterns is intentionally NOT included: patterns are not slot-
	// addressable, and adding them would force PSubscribe-only PubSubs to
	// pin to a single node based on pattern-string hash, regressing the
	// existing random-node behaviour.
	channels := slices.Collect(maps.Keys(c.schannels))
	channels = append(channels, slices.Collect(maps.Keys(c.channels))...)
	channels = append(channels, newChannels...)

	cn, err := c.newConn(ctx, c.opt.Addr, channels, func(cn *pool.Conn) {
		// Bind the callback to this connection so a re-auth scheduled for it
		// never reaches a replacement connection (see PubSub.reauth).
		cn.SetPubSubReAuth(func(username, password string) error {
			return c.reauth(cn, username, password)
		})
	})
	if err != nil {
		return nil, err
	}

	if err := c.resubscribe(ctx, cn); err != nil {
		_ = c.closeConn(cn)
		return nil, err
	}

	c.cn = cn
	return cn, nil
}

func (c *PubSub) writeCmd(ctx context.Context, cn *pool.Conn, cmd Cmder) error {
	return cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, cmd)
	})
}

func (c *PubSub) resubscribe(ctx context.Context, cn *pool.Conn) error {
	var firstErr error

	if len(c.channels) > 0 {
		firstErr = c._subscribe(ctx, cn, "subscribe", slices.Collect(maps.Keys(c.channels)))
	}

	if len(c.patterns) > 0 {
		err := c._subscribe(ctx, cn, "psubscribe", slices.Collect(maps.Keys(c.patterns)))
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if len(c.schannels) > 0 {
		err := c._subscribe(ctx, cn, "ssubscribe", slices.Collect(maps.Keys(c.schannels)))
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

func (c *PubSub) _subscribe(
	ctx context.Context, cn *pool.Conn, redisCmd string, channels []string,
) error {
	args := make([]interface{}, 0, 1+len(channels))
	args = append(args, redisCmd)
	for _, channel := range channels {
		args = append(args, channel)
	}
	if c.redirect != nil && redisCmd == "ssubscribe" {
		if c.ssubs == nil || c.ssubsCn != cn {
			c.ssubs, c.ssubsCn = make(map[string]int), cn
		}
		for _, channel := range channels {
			c.ssubs[channel]++
		}
	}
	cmd := NewSliceCmd(ctx, args...)
	return c.writeCmd(ctx, cn, cmd)
}

func (c *PubSub) releaseConnWithLock(
	ctx context.Context,
	cn *pool.Conn,
	err error,
	allowTimeout bool,
) {
	c.mu.Lock()
	c.releaseConn(ctx, cn, err, allowTimeout)
	c.mu.Unlock()
}

func (c *PubSub) releaseConn(ctx context.Context, cn *pool.Conn, err error, allowTimeout bool) {
	if c.cn != cn {
		return
	}

	if !cn.IsUsable() || cn.ShouldHandoff() {
		c.reconnect(ctx, fmt.Errorf("pubsub: connection is not usable"))
		return
	}

	if isBadConn(err, allowTimeout, c.opt.Addr) {
		c.reconnect(ctx, err)
	}
}

// forceReconnect closes the current connection and re-dials through the
// PubSub's connection factory, resubscribing to all channels and patterns.
// MultiDBClient uses it to move subscriptions to the new active database after
// a failover.
func (c *PubSub) forceReconnect(ctx context.Context, reason error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	// A canceled ctx means a newer switch superseded this one; its own
	// reconnect may already hold the new connection.
	if ctx.Err() != nil {
		return
	}
	// Nothing to move: an empty handle dials lazily on first use.
	if c.cn == nil && len(c.channels) == 0 && len(c.patterns) == 0 && len(c.schannels) == 0 {
		return
	}
	c.reconnect(ctx, reason)
}

func (c *PubSub) reconnect(ctx context.Context, reason error) {
	if c.cn != nil && c.cn.ShouldHandoff() {
		newEndpoint := c.cn.GetHandoffEndpoint()
		// If new endpoint is NULL, use the original address
		if newEndpoint == internal.RedisNull {
			newEndpoint = c.opt.Addr
		}

		if newEndpoint != "" {
			// Update the address in the options
			oldAddr := c.cn.RemoteAddr().String()
			c.opt.Addr = newEndpoint
			internal.Logger.Printf(ctx, "pubsub: reconnecting to new endpoint %s (was %s)", newEndpoint, oldAddr)
		}
	}
	_ = c.closeTheCn(reason)
	_, _ = c.conn(ctx, nil)
}

func (c *PubSub) closeTheCn(reason error) error {
	if c.cn == nil {
		return nil
	}
	c.cn.SetPubSubReAuth(nil)
	c.authPending = 0
	c.ssubs, c.ssubsCn = nil, nil
	c.closeRotatedFrom()
	c.rotatedFrom = nil
	c.rotationUnsubs = nil
	c.rotateAgain = false
	c.cmd = nil
	err := c.closeConn(c.cn)
	c.cn = nil
	return err
}

func (c *PubSub) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return pool.ErrClosed
	}
	c.closed = true
	close(c.exit)

	// Call cleanup callback if set
	if c.onClose != nil {
		c.onClose()
	}

	return c.closeTheCn(pool.ErrClosed)
}

// Subscribe the client to the specified channels. It returns
// empty subscription if there are no channels.
func (c *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "subscribe", channels...)
	if c.channels == nil {
		c.channels = make(map[string]struct{})
	}
	for _, s := range channels {
		c.channels[s] = struct{}{}
	}
	return err
}

// PSubscribe the client to the given patterns. It returns
// empty subscription if there are no patterns.
func (c *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "psubscribe", patterns...)
	if c.patterns == nil {
		c.patterns = make(map[string]struct{})
	}
	for _, s := range patterns {
		c.patterns[s] = struct{}{}
	}
	return err
}

// SSubscribe Subscribes the client to the specified shard channels.
func (c *PubSub) SSubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "ssubscribe", channels...)
	if c.schannels == nil {
		c.schannels = make(map[string]struct{})
	}
	for _, s := range channels {
		c.schannels[s] = struct{}{}
	}
	return err
}

// Unsubscribe the client from the given channels, or from all of
// them if none is given.
func (c *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(channels) > 0 {
		for _, channel := range channels {
			delete(c.channels, channel)
		}
	} else {
		// Unsubscribe from all channels.
		clear(c.channels)
	}

	err := c.subscribe(ctx, "unsubscribe", channels...)
	return err
}

// PUnsubscribe the client from the given patterns, or from all of
// them if none is given.
func (c *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(patterns) > 0 {
		for _, pattern := range patterns {
			delete(c.patterns, pattern)
		}
	} else {
		// Unsubscribe from all patterns.
		clear(c.patterns)
	}

	err := c.subscribe(ctx, "punsubscribe", patterns...)
	return err
}

// SUnsubscribe unsubscribes the client from the given shard channels,
// or from all of them if none is given.
func (c *PubSub) SUnsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(channels) > 0 {
		for _, channel := range channels {
			delete(c.schannels, channel)
		}
	} else {
		// Unsubscribe from all channels.
		clear(c.schannels)
	}

	err := c.subscribe(ctx, "sunsubscribe", channels...)
	return err
}

func (c *PubSub) subscribe(ctx context.Context, redisCmd string, channels ...string) error {
	cn, err := c.conn(ctx, channels)
	if err != nil {
		return err
	}

	err = c._subscribe(ctx, cn, redisCmd, channels)
	c.releaseConn(ctx, cn, err, false)
	return err
}

func (c *PubSub) Ping(ctx context.Context, payload ...string) error {
	args := []interface{}{"ping"}
	if len(payload) == 1 {
		args = append(args, payload[0])
	}
	cmd := NewCmd(ctx, args...)

	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c.conn(ctx, nil)
	if err != nil {
		return err
	}

	err = c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	return err
}

// ClientSetName assigns  a namee to the PubSub connection using  CLIENT SETNAME,
// The name is visible in CLIENT LIST output and is useful for debugging
// and identifying connections in a redis instance.
func (c *PubSub) ClientSetName(ctx context.Context, name string) error {
	cmd := NewStatusCmd(ctx, "client", "setname", name)

	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c.conn(ctx, nil)
	if err != nil {
		return err
	}

	err = c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	return err
}

// Subscription received after a successful subscription to channel.
type Subscription struct {
	// Can be "subscribe", "unsubscribe", "psubscribe" or "punsubscribe".
	Kind string
	// Channel name we have subscribed to.
	Channel string
	// Number of channels we are currently subscribed to.
	Count int
}

func (m *Subscription) String() string {
	return fmt.Sprintf("%s: %s", m.Kind, m.Channel)
}

// Message received as result of a PUBLISH command issued by another client.
type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

func (m *Message) String() string {
	return fmt.Sprintf("Message<%s: %s>", m.Channel, m.Payload)
}

// Pong received as result of a PING command issued by another client.
type Pong struct {
	Payload string
}

func (p *Pong) String() string {
	if p.Payload != "" {
		return fmt.Sprintf("Pong<%s>", p.Payload)
	}
	return "Pong"
}

func (c *PubSub) newMessage(ctx context.Context, cn *pool.Conn, reply interface{}) (interface{}, error) {
	switch reply := reply.(type) {
	case string:
		return &Pong{
			Payload: reply,
		}, nil
	case []interface{}:
		switch kind := reply[0].(string); kind {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe":
			// Can be nil in case of "unsubscribe".
			channel, _ := reply[1].(string)
			return &Subscription{
				Kind:    kind,
				Channel: channel,
				Count:   int(reply[2].(int64)),
			}, nil
		case "message", "smessage":
			channel := reply[1].(string)
			sharded := kind == "smessage"
			switch payload := reply[2].(type) {
			case string:
				msg := &Message{
					Channel: channel,
					Payload: payload,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			case []interface{}:
				ss := make([]string, len(payload))
				for i, s := range payload {
					ss[i] = s.(string)
				}
				msg := &Message{
					Channel:      channel,
					PayloadSlice: ss,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			case nil:
				// CLIENT TRACKING ... REDIRECT over RESP2 sends a null instead of
				// the keys on __redis__:invalidate when every key is invalidated
				// (FLUSHALL, FLUSHDB). It arrives with no Payload or PayloadSlice.
				msg := &Message{
					Channel: channel,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			default:
				return nil, fmt.Errorf("redis: unsupported pubsub message payload: %T", payload)
			}
		case "pmessage":
			channel := reply[2].(string)
			msg := &Message{
				Pattern: reply[1].(string),
				Channel: channel,
				Payload: reply[3].(string),
			}
			// Record PubSub message received (pattern message, not sharded)
			c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, false)
			return msg, nil
		case "pong":
			return &Pong{
				Payload: reply[1].(string),
			}, nil
		default:
			return nil, fmt.Errorf("redis: unsupported pubsub message: %q", kind)
		}
	default:
		return nil, fmt.Errorf("redis: unsupported pubsub message: %#v", reply)
	}
}

// isAuthReplyError reports whether err is a rejection that only AUTH
// returns: WRONGPASS/NOAUTH, or the error for a password-only AUTH when
// the default user has no password configured.
func isAuthReplyError(err error) bool {
	return IsAuthError(err) || strings.HasPrefix(err.Error(), "ERR AUTH ")
}

// ReceiveTimeout acts like Receive but returns an error if message
// is not received in time. This is low-level API and in most cases
// Channel should be used instead.
func (c *PubSub) ReceiveTimeout(ctx context.Context, timeout time.Duration) (interface{}, error) {
	// Don't hold the lock to allow subscriptions and pings.
	cn, err := c.connWithLock(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.cmd == nil {
		c.cmd = NewCmd(ctx)
	}
	cmd := c.cmd
	if c.drainPending() {
		// Drain the connection a rotation replaced before reading the new one.
		cn = c.rotatedFrom
	}
	c.mu.Unlock()

	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	for {

		err = cn.WithReader(ctx, timeout, func(rd *proto.Reader) error {
			// To be sure there are no buffered push notifications, we process them before reading the reply
			if err := c.processPendingPushNotificationWithReader(ctx, cn, rd); err != nil {
				// Log the error but don't fail the command execution
				// Push notification processing errors shouldn't break normal Redis operations
				internal.Logger.Printf(ctx, "push: conn[%d] error processing pending notifications before reading reply: %v", cn.GetID(), err)
			}
			return cmd.readReply(rd)
		})
		if err != nil {
			c.mu.Lock()
			if cn == c.rotatedFrom && c.cn != nil && c.rotationErrReply(err) {
				// A credentials rotation replaced the connection under this
				// read. Continue on the replacement.
				if c.drainPending() {
					c.endDrain()
				}
				cn = c.cn
				c.mu.Unlock()
				continue
			}
			c.mu.Unlock()
			if isRedisError(err) {
				c.mu.Lock()
				// Only an error that AUTH alone returns is taken as the
				// reply to the pending in-place AUTH; any other error
				// (e.g. NOPERM for a SUBSCRIBE) belongs to another
				// command. AUTH is exempt from ACL checks, so it never
				// fails with NOPERM.
				if c.authPending > 0 && isAuthReplyError(err) {
					c.authPending--
					c.reconnect(ctx, err)
					c.mu.Unlock()
					return nil, err
				}
				if c.followMoved(ctx, cn, err, deadline) {
					cn = c.cn
					c.mu.Unlock()
					if !deadline.IsZero() {
						timeout = time.Until(deadline)
						if timeout <= 0 {
							// The next call reads from the new connection.
							return nil, os.ErrDeadlineExceeded
						}
					}
					continue
				}
				c.mu.Unlock()
			}
			c.releaseConnWithLock(ctx, cn, err, timeout > 0)
			return nil, err
		}

		c.mu.Lock()
		if cn == c.rotatedFrom && c.cn != nil && c.drainPending() {
			if internal, done := c.rotationReply(cmd.Val()); internal {
				if done {
					c.endDrain()
					cn = c.cn
				}
				c.mu.Unlock()
				continue
			}
		}
		if c.authPending > 0 {
			if val, ok := cmd.Val().(string); ok && strings.EqualFold(val, "OK") {
				c.authPending--
				c.mu.Unlock()
				continue
			}
		}
		c.trackShardReply(ctx, cn, cmd.Val())
		c.mu.Unlock()

		break
	}

	c.releaseConnWithLock(ctx, cn, nil, timeout > 0)
	return c.newMessage(ctx, cn, cmd.Val())
}

// trackShardReply subscribes again to a shard channel that the server
// unsubscribed on its own. A cluster node does that when it stops owning the
// slot of the channel. The node then confirms the subscription, or replies with
// a MOVED error that followMoved handles.
func (c *PubSub) trackShardReply(ctx context.Context, cn *pool.Conn, reply interface{}) {
	if c.redirect == nil || cn != c.cn {
		return
	}
	vals, ok := reply.([]interface{})
	if !ok || len(vals) < 2 {
		return
	}
	channel, _ := vals[1].(string)
	switch vals[0] {
	case "ssubscribe":
		c.redirects = 0
		if c.ssubs[channel] > 1 {
			c.ssubs[channel]--
		} else {
			delete(c.ssubs, channel)
		}
	case "sunsubscribe":
		// The reply to an SSUBSCRIBE that is still pending comes later and
		// shows whether the node serves the channel.
		if _, ok := c.schannels[channel]; !ok || c.ssubs[channel] > 0 {
			return
		}
		err := c._subscribe(ctx, cn, "ssubscribe", []string{channel})
		c.releaseConn(ctx, cn, err, false)
	}
}

// followMoved reconnects to the node that a MOVED reply to SSUBSCRIBE points
// to. It reports whether the caller can read on from the new connection instead
// of returning err. A connection that also has shard channels in other slots
// stays, because the new node does not serve them.
func (c *PubSub) followMoved(ctx context.Context, cn *pool.Conn, err error, deadline time.Time) bool {
	if c.redirect == nil || cn != c.cn {
		return false
	}
	// The error can be the reply to any pending SSUBSCRIBE, so reset the counts.
	// A count that is too low costs only one more confirmation.
	clear(c.ssubs)
	addr, ok := IsMovedError(err)
	if !ok || len(c.schannels) == 0 {
		return false
	}
	for channel := range c.schannels {
		// The error is "MOVED <slot> <addr>".
		if !strings.Contains(err.Error(), fmt.Sprintf("MOVED %d ", clusterKeySlot(channel))) {
			return false
		}
	}
	follow, backoff := c.redirect(ctx, cn, addr, c.redirects)
	c.redirects++
	if !deadline.IsZero() {
		backoff = min(backoff, time.Until(deadline))
	}
	// If ctx ends here, the next Receive connects again.
	_ = internal.Sleep(ctx, backoff)
	if !follow {
		_ = c.closeTheCn(err)
		return false
	}
	c.reconnect(ctx, err)
	return c.cn != nil
}

// Receive returns a message as a Subscription, Message, Pong or error.
// See PubSub example for details. This is low-level API and in most cases
// Channel should be used instead.
// Receive returns a message as a Subscription, Message, Pong, or an error.
// See PubSub example for details. This is a low-level API and in most cases
// Channel should be used instead.
// This method blocks until a message is received or an error occurs.
// It may return early with an error if the context is canceled, the connection fails,
// or other internal errors occur.
func (c *PubSub) Receive(ctx context.Context) (interface{}, error) {
	return c.ReceiveTimeout(ctx, 0)
}

// ReceiveMessage returns a Message or error ignoring Subscription and Pong
// messages. This is low-level API and in most cases Channel should be used
// instead.
func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	for {
		msg, err := c.Receive(ctx)
		if err != nil {
			return nil, err
		}

		switch msg := msg.(type) {
		case *Subscription:
			// Ignore.
		case *Pong:
			// Ignore.
		case *Message:
			return msg, nil
		default:
			err := fmt.Errorf("redis: unknown message: %T", msg)
			return nil, err
		}
	}
}

func (c *PubSub) getContext() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cmd != nil {
		return c.cmd.ctx
	}
	return context.Background()
}

//------------------------------------------------------------------------------

// Channel returns a Go channel for concurrently receiving messages.
// The channel is closed together with the PubSub. If the Go channel
// is blocked full for 1 minute the message is dropped.
// Receive* APIs can not be used after channel is created.
//
// If the PubSub was created with a sticky error (e.g. Ring subscribe on empty
// ring or shard lookup failure), or if Channel is called after
// ChannelWithSubscriptions, a warning is logged and an already-closed channel is
// returned.
//
// go-redis periodically sends ping messages to test connection health
// and re-subscribes if ping can not received for 1 minute.
func (c *PubSub) Channel(opts ...ChannelOption) <-chan *Message {
	c.mu.Lock()
	if c.stickyErr != nil && !c.closed {
		err := c.stickyErr
		c.mu.Unlock()
		internal.Logger.Printf(context.Background(),
			"redis: Channel returning closed channel due to sticky error: %s", err)
		ch := make(chan *Message)
		close(ch)
		return ch
	}
	c.mu.Unlock()

	c.chOnce.Do(func() {
		c.msgCh = newChannel(c, opts...)
		c.msgCh.initMsgChan()
	})
	if c.msgCh == nil {
		// Already using ChannelWithSubscriptions — return a closed channel
		// instead of panicking so callers can recover (issue #3761).
		// Use Background: getContext reads c.cmd which the other channel's
		// Receive loop may write concurrently (data race under -race).
		internal.Logger.Printf(context.Background(),
			"redis: Channel can't be called after ChannelWithSubscriptions")
		ch := make(chan *Message)
		close(ch)
		return ch
	}
	return c.msgCh.msgCh
}

// ChannelSize is like Channel, but creates a Go channel
// with specified buffer size.
//
// Deprecated: use Channel(WithChannelSize(size)), remove in v9.
func (c *PubSub) ChannelSize(size int) <-chan *Message {
	return c.Channel(WithChannelSize(size))
}

// ChannelWithSubscriptions is like Channel, but message type can be either
// *Subscription or *Message. Subscription messages can be used to detect
// reconnections.
//
// If the PubSub was created with a sticky error (e.g. Ring subscribe on empty
// ring or shard lookup failure), or if ChannelWithSubscriptions is called after
// Channel or ChannelSize, a warning is logged and an already-closed channel is
// returned.
//
// ChannelWithSubscriptions can not be used together with Channel or ChannelSize.
func (c *PubSub) ChannelWithSubscriptions(opts ...ChannelOption) <-chan interface{} {
	c.mu.Lock()
	if c.stickyErr != nil && !c.closed {
		err := c.stickyErr
		c.mu.Unlock()
		internal.Logger.Printf(context.Background(),
			"redis: ChannelWithSubscriptions returning closed channel due to sticky error: %s", err)
		ch := make(chan interface{})
		close(ch)
		return ch
	}
	c.mu.Unlock()

	c.chOnce.Do(func() {
		c.allCh = newChannel(c, opts...)
		c.allCh.initAllChan()
	})
	if c.allCh == nil {
		// Already using Channel — return a closed channel instead of panicking
		// so callers can recover (issue #3761).
		// Use Background: getContext reads c.cmd which the other channel's
		// Receive loop may write concurrently (data race under -race).
		internal.Logger.Printf(context.Background(),
			"redis: ChannelWithSubscriptions can't be called after Channel")
		ch := make(chan interface{})
		close(ch)
		return ch
	}
	return c.allCh.allCh
}

// pushProcessorFor returns the processor for pushes arriving on cn, or nil
// when pushes are not processed on that connection: no RESP3, or no
// processor. With processorFor set (MultiDB), the connection's owner decides
// both, since its protocol and its processor may differ from the ones this
// PubSub was created with.
func (c *PubSub) pushProcessorFor(cn *pool.Conn) push.NotificationProcessor {
	if c.processorFor != nil {
		return c.processorFor(cn)
	}
	if c.opt.Protocol != 3 {
		return nil
	}
	return c.pushProcessor
}

func (c *PubSub) processPendingPushNotificationWithReader(ctx context.Context, cn *pool.Conn, rd *proto.Reader) error {
	processor := c.pushProcessorFor(cn)
	if processor == nil {
		return nil
	}

	// Create handler context with client, connection pool, and connection information
	handlerCtx := c.pushNotificationHandlerContext(cn)
	return processor.ProcessPendingNotifications(ctx, handlerCtx, rd)
}

func (c *PubSub) pushNotificationHandlerContext(cn *pool.Conn) push.NotificationHandlerContext {
	// PubSub doesn't have a client or connection pool, so we pass nil for those
	// PubSub connections are blocking
	return push.NotificationHandlerContext{
		PubSub:     c,
		Conn:       cn,
		IsBlocking: true,
	}
}

type ChannelOption func(c *channel)

// WithChannelSize specifies the Go chan size that is used to buffer incoming messages.
//
// The default is 100 messages.
func WithChannelSize(size int) ChannelOption {
	return func(c *channel) {
		c.chanSize = size
	}
}

// WithChannelHealthCheckInterval specifies the health check interval.
// PubSub will ping Redis Server if it does not receive any messages within the interval.
// To disable health check, use zero interval.
//
// The default is 3 seconds.
func WithChannelHealthCheckInterval(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.checkInterval = d
	}
}

// WithChannelSendTimeout specifies the channel send timeout after which
// the message is dropped.
//
// The default is 60 seconds.
func WithChannelSendTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.chanSendTimeout = d
	}
}

// WithChannelPingTimeout specifies the timeout for the health-check ping.
//
// The default is 5 seconds.
func WithChannelPingTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.pingTimeout = d
	}
}

// WithChannelReconnectTimeout specifies the timeout for reconnecting after
// a failed health-check ping.
//
// The default is 10 seconds.
func WithChannelReconnectTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.reconnectTimeout = d
	}
}

type channel struct {
	pubSub *PubSub

	msgCh chan *Message
	allCh chan interface{}
	ping  chan struct{}

	chanSize         int
	chanSendTimeout  time.Duration
	checkInterval    time.Duration
	pingTimeout      time.Duration
	reconnectTimeout time.Duration
}

func newChannel(pubSub *PubSub, opts ...ChannelOption) *channel {
	c := &channel{
		pubSub: pubSub,

		chanSize:         100,
		chanSendTimeout:  time.Minute,
		checkInterval:    3 * time.Second,
		pingTimeout:      5 * time.Second,
		reconnectTimeout: 10 * time.Second,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.checkInterval > 0 {
		c.initHealthCheck()
	}
	return c
}

func (c *channel) initHealthCheck() {
	c.ping = make(chan struct{}, 1)

	go func() {
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		for {
			timer.Reset(c.checkInterval)
			select {
			case <-c.ping:
				select {
				case <-timer.C:
				default:
				}
			case <-timer.C:
				ctx, cancel := context.WithTimeout(context.Background(), c.pingTimeout)
				pingErr := c.pubSub.Ping(ctx)
				cancel()

				if pingErr != nil {
					c.pubSub.mu.Lock()
					reconnectCtx, reconnectCancel := context.WithTimeout(context.Background(), c.reconnectTimeout)
					c.pubSub.reconnect(reconnectCtx, pingErr)
					reconnectCancel()
					c.pubSub.mu.Unlock()
				}
			case <-c.pubSub.exit:
				return
			}
		}
	}()
}

// initMsgChan must be in sync with initAllChan.
func (c *channel) initMsgChan() {
	ctx := context.TODO()
	c.msgCh = make(chan *Message, c.chanSize)

	go func() {
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		var errCount int
		for {
			msg, err := c.pubSub.Receive(ctx)
			if err != nil {
				if err == pool.ErrClosed {
					close(c.msgCh)
					return
				}
				if errCount > 0 {
					time.Sleep(100 * time.Millisecond)
				}
				errCount++
				continue
			}

			errCount = 0

			// Any message is as good as a ping.
			select {
			case c.ping <- struct{}{}:
			default:
			}

			switch msg := msg.(type) {
			case *Subscription:
				// Ignore.
			case *Pong:
				// Ignore.
			case *Message:
				timer.Reset(c.chanSendTimeout)
				select {
				case c.msgCh <- msg:
					if !timer.Stop() {
						<-timer.C
					}
				case <-timer.C:
					internal.Logger.Printf(
						ctx, "redis: %v channel is full for %s (message is dropped)",
						c, c.chanSendTimeout,
					)
				}
			default:
				internal.Logger.Printf(ctx, "redis: unknown message type: %T", msg)
			}
		}
	}()
}

// initAllChan must be in sync with initMsgChan.
func (c *channel) initAllChan() {
	ctx := context.TODO()
	c.allCh = make(chan interface{}, c.chanSize)

	go func() {
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		var errCount int
		for {
			msg, err := c.pubSub.Receive(ctx)
			if err != nil {
				if err == pool.ErrClosed {
					close(c.allCh)
					return
				}
				if errCount > 0 {
					time.Sleep(100 * time.Millisecond)
				}
				errCount++
				continue
			}

			errCount = 0

			// Any message is as good as a ping.
			select {
			case c.ping <- struct{}{}:
			default:
			}

			switch msg := msg.(type) {
			case *Pong:
				// Ignore.
			case *Subscription, *Message:
				timer.Reset(c.chanSendTimeout)
				select {
				case c.allCh <- msg:
					if !timer.Stop() {
						<-timer.C
					}
				case <-timer.C:
					internal.Logger.Printf(
						ctx, "redis: %v channel is full for %s (message is dropped)",
						c, c.chanSendTimeout,
					)
				}
			default:
				internal.Logger.Printf(ctx, "redis: unknown message type: %T", msg)
			}
		}
	}()
}

// reauth re-authenticates target, the connection the credentials update was
// scheduled for.
func (c *PubSub) reauth(target *pool.Conn, username, password string) error {
	rotate, err := c.reauthLocked(target, username, password)
	if rotate {
		// On RESP2 a subscribed connection rejects AUTH. Move the
		// subscriptions to a new connection that authenticates with the new
		// credentials. The dial runs without c.mu.
		return c.rotateRESP2(target)
	}
	return err
}

// reauthLocked sends AUTH on a RESP3 connection, or reports that a RESP2
// connection must be rotated.
func (c *PubSub) reauthLocked(target *pool.Conn, username, password string) (rotate bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return false, pool.ErrClosed
	}
	if c.cn == nil {
		return false, errors.New("redis: pubsub connection is not ready for re-authentication")
	}
	if c.cn != target && target == c.rotatingTo {
		// A rotation is dialing target and has not swapped it in yet.
		c.rotateAgain = true
		return false, nil
	}
	if c.cn != target {
		// The connection was replaced (reconnect, handoff) after the re-auth
		// was scheduled. The replacement authenticated with the provider's
		// current credentials when it was dialed, so sending AUTH to it here
		// could only apply credentials that are older than that.
		return false, nil
	}
	cn := c.cn

	if !cn.IsResp3() {
		return true, nil
	}

	ctx := context.Background()
	var cmd *StatusCmd
	if username != "" {
		cmd = NewStatusCmd(ctx, "AUTH", username, password)
	} else {
		cmd = NewStatusCmd(ctx, "AUTH", password)
	}

	err = c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	if err != nil {
		return false, err
	}
	if c.cn == cn {
		c.authPending++
	}
	return false, nil
}

// rotateRESP2 replaces target with a new connection that authenticated with
// the current credentials and is subscribed to the same channels. The old
// connection is unsubscribed and drained by the reader; see ReceiveTimeout.
func (c *PubSub) rotateRESP2(target *pool.Conn) error {
	c.mu.Lock()
	if c.closed || c.cn != target {
		c.mu.Unlock()
		return nil
	}
	if c.drainPending() {
		// One drain at a time. The rotation runs when the drain ends.
		c.rotateAgain = true
		c.mu.Unlock()
		return nil
	}
	addr := c.opt.Addr
	channels := slices.Collect(maps.Keys(c.schannels))
	channels = append(channels, slices.Collect(maps.Keys(c.channels))...)
	c.mu.Unlock()

	timeout := c.opt.DialTimeout + c.opt.ReadTimeout + c.opt.WriteTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var dialing *pool.Conn
	newCn, err := c.newConn(ctx, addr, channels, func(cn *pool.Conn) {
		c.mu.Lock()
		dialing = cn
		c.rotatingTo = cn
		c.mu.Unlock()
		cn.SetPubSubReAuth(func(username, password string) error {
			return c.reauth(cn, username, password)
		})
	})

	c.mu.Lock()
	defer c.mu.Unlock()
	if dialing != nil && c.rotatingTo == dialing {
		c.rotatingTo = nil
	}
	if err != nil {
		// Keep the old connection. It stays authenticated until the server
		// closes it, and the normal reconnect then uses the current
		// credentials.
		c.rotateAgain = false
		return fmt.Errorf("redis: pubsub credentials rotation: %w", err)
	}
	if c.closed || c.cn != target {
		_ = c.closeConn(newCn)
		return nil
	}

	// Unsubscribe the old connection before subscribing the new one, so no
	// message is delivered on both. The fence PING is answered after every
	// message the server queued on the old connection.
	c.rotationSeq++
	fence := fmt.Sprintf("go-redis-rotation-%d-%d", target.GetID(), c.rotationSeq)
	unsubs, fenceErr := c.writeRotationFence(ctx, target, fence)

	// Subscribe with the channel sets as they are now; they may have
	// changed during the dial.
	if err := c.resubscribe(ctx, newCn); err != nil {
		_ = c.closeConn(newCn)
		// The old connection may already be unsubscribed, whether or not
		// the fence write failed, so restore the subscriptions on a fresh
		// connection.
		c.reconnect(ctx, err)
		return fmt.Errorf("redis: pubsub credentials rotation: %w", err)
	}
	target.SetPubSubReAuth(nil)
	c.authPending = 0
	c.cn = newCn
	c.rotatedFrom = target
	c.rotatedFromClosed = false
	c.rotationFence = fence
	c.rotationUnsubs = unsubs
	if fenceErr != nil {
		c.endDrain()
		return nil
	}
	time.AfterFunc(rotationDrainTimeout, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.rotatedFrom == target && !c.rotatedFromClosed {
			c.endDrain()
		}
	})
	return nil
}

// drainPending reports whether a replaced connection is still being
// drained. c.mu must be held.
func (c *PubSub) drainPending() bool {
	return c.rotatedFrom != nil && !c.rotatedFromClosed
}

// rotationErrReply reports whether err, read from the connection being
// drained after a rotation, ends the drain. A non-Redis error means the
// connection failed or the drain closed it. A Redis error after every
// rotation unsubscribe reply is the fence's reply (for example NOPERM when
// the old user may not run PING), since replies come in write order. Any
// other Redis error belongs to the caller's own command and leaves the old
// connection usable, with messages possibly still queued. c.mu must be held.
func (c *PubSub) rotationErrReply(err error) bool {
	if !isRedisError(err) {
		return true
	}
	return c.drainPending() && len(c.rotationUnsubs) == 0
}

// endDrain closes the replaced connection and starts a rotation that was
// requested while the drain was pending. It keeps rotatedFrom, marked
// closed, so a read still blocked on it sees the close error as part of the
// rotation and continues on c.cn. c.mu must be held.
func (c *PubSub) endDrain() {
	c.closeRotatedFrom()
	c.rotationUnsubs = nil
	if c.rotateAgain && c.cn != nil && !c.closed {
		c.rotateAgain = false
		cn := c.cn
		go func() {
			defer func() {
				if r := recover(); r != nil {
					internal.Logger.Printf(context.Background(), "redis: pubsub credentials rotation panic: %v", r)
				}
			}()
			if err := c.rotateRESP2(cn); err != nil {
				internal.Logger.Printf(context.Background(), "%v", err)
			}
		}()
	}
}

// writeRotationFence unsubscribes cn from everything and writes the fence
// PING after it. It returns the unsubscribe replies to expect, keyed by
// kind and name.
func (c *PubSub) writeRotationFence(ctx context.Context, cn *pool.Conn, fence string) (map[string]struct{}, error) {
	kinds := []struct {
		cmd string
		set map[string]struct{}
	}{
		{"unsubscribe", c.channels},
		{"punsubscribe", c.patterns},
		{"sunsubscribe", c.schannels},
	}
	unsubs := make(map[string]struct{})
	for _, k := range kinds {
		if len(k.set) == 0 {
			continue
		}
		for name := range k.set {
			unsubs[k.cmd+":"+name] = struct{}{}
		}
		if err := c.writeCmd(ctx, cn, NewSliceCmd(ctx, k.cmd)); err != nil {
			return nil, err
		}
	}
	return unsubs, c.writeCmd(ctx, cn, NewCmd(ctx, "ping", fence))
}

// closeRotatedFrom closes the connection replaced by a rotation, once.
// c.mu must be held.
func (c *PubSub) closeRotatedFrom() {
	if c.rotatedFrom == nil || c.rotatedFromClosed {
		return
	}
	c.rotatedFromClosed = true
	_ = c.closeConn(c.rotatedFrom)
}

// rotationReply reports whether reply, read from the connection being
// drained after a rotation, is internal to the rotation, and whether it is
// the fence pong that ends the drain. Unsubscribe replies for the user's
// own Unsubscribe calls are not internal. c.mu must be held.
func (c *PubSub) rotationReply(reply interface{}) (internal, done bool) {
	// Once every subscription is gone the connection leaves subscribed mode
	// and PING returns the payload as a plain bulk string.
	if str, ok := reply.(string); ok && str == c.rotationFence {
		return true, true
	}
	arr, ok := reply.([]interface{})
	if !ok || len(arr) < 2 {
		return false, false
	}
	kind, _ := arr[0].(string)
	kind = strings.ToLower(kind)
	switch kind {
	case "unsubscribe", "punsubscribe", "sunsubscribe":
		name, _ := arr[1].(string)
		key := kind + ":" + name
		if _, ok := c.rotationUnsubs[key]; ok {
			delete(c.rotationUnsubs, key)
			return true, false
		}
	case "pong":
		payload, _ := arr[1].(string)
		if payload == c.rotationFence {
			return true, true
		}
	}
	return false, false
}
