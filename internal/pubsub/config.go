package pubsub

import (
	"time"

	"github.com/redis/go-redis/v9/internal/otel"
)

// DefaultBacklogLimit is the per-handle backlog cap (see
// Config.BacklogLimit): 32 MiB, the server's default hard
// client-output-buffer-limit for pub/sub clients, which bounded a slow
// subscriber's dedicated connection before the connection was shared.
const DefaultBacklogLimit = 32 << 20

// Config carries the settings the Manager reads from the client's
// Options. The root redis package applies option defaulting
// (Options.init) before building a Config, so every field arrives
// resolved: the manager applies no defaults of its own.
type Config struct {
	// Recorder receives message and delivery drop metrics; nil means the
	// global recorder. The root package passes the owning client's.
	Recorder otel.Recorder

	// Addr is the target every (re)connect dials; a handoff can redirect
	// the manager by rewriting it.
	Addr string

	// WriteTimeout bounds every command write on the shared connection.
	// Writes run under the manager lock, so they are always bounded:
	// <= 0 means fallbackWriteTimeout, never "no deadline".
	WriteTimeout time.Duration

	// MinRetryBackoff and ReconnectMaxBackoff bound the read loop's
	// exponential reconnect backoff between dials.
	MinRetryBackoff     time.Duration
	ReconnectMaxBackoff time.Duration

	// DialRetries is the number of extra attempts a dial makes after a
	// failed one before the failure is reported; <= 0 means none.
	DialRetries int
	// DialRetryBackoff is the pause between a dial's attempts; attempt is
	// 0-based (0: the pause after the first failed attempt), and a
	// negative result means none. The root package passes the client's
	// dial retry policy (Options.DialerRetryBackoff / DialerRetryTimeout),
	// so the shared connection is dialed like the pool's. nil falls back
	// to the reconnect backoff above.
	DialRetryBackoff func(attempt int) time.Duration

	// HealthCheckInterval is how long the shared connection may stay
	// silent before a health-check PING; <= 0 disables the health
	// check.
	HealthCheckInterval time.Duration
	// SubscribeRetryInterval is the cadence at which subscribes the
	// server rejected with an error reply are re-sent; <= 0 disables
	// the retries (the root package defaults it via
	// Options.PubSubSubscribeRetryInterval).
	SubscribeRetryInterval time.Duration
	// PingTimeout bounds the health-check PING: the write, and the wait
	// for the server's reply (any inbound frame) that follows it; no
	// reply in time drops the connection. <= 0 removes both the probe's
	// deadline (the write still honours WriteTimeout) and the reply
	// requirement.
	PingTimeout time.Duration
	// ReconnectTimeout bounds each dial attempt of the shared
	// connection; <= 0 leaves the dial function's own bound.
	ReconnectTimeout time.Duration

	// SendTimeout bounds each consumer-view send (see pump); <= 0
	// blocks instead. The root package defaults it to one minute, as the
	// per-connection PubSub did. It is the default:
	// WithChannelSendTimeout overrides it for one consumer channel.
	SendTimeout time.Duration

	// BacklogLimit caps, in bytes, the messages a handle queues behind
	// its full events buffer (see handle.backlog); a message over it is
	// dropped. Confirmations, pongs and errors are never dropped. <= 0
	// means DefaultBacklogLimit.
	BacklogLimit int

	// RESP2 marks a RESP2 connection: commands other than the
	// subscribe family and PING are refused while it is subscribed.
	RESP2 bool

	// LogInterval rate-limits recurring warning logs.
	LogInterval time.Duration

	// ChanSize is the buffer size of a handle's events stream and of the
	// consumer channels. It is the default: WithChannelSize overrides it
	// for one consumer channel (the events stream keeps this size).
	ChanSize int
}
