package pubsub

// pubSubError is a string-based error type so the pub/sub sentinel
// errors below can be true constants (errors.New values cannot).
// errors.Is still matches them, directly or through %w wrapping.
type pubSubError string

func (e pubSubError) Error() string { return string(e) }

// Every pub/sub sentinel error, in one place.
const (
	// errPubSubNoConn is the error for a caller that needs the shared
	// connection while the manager has no connection. For example, the
	// manager has no connection after a failed reconnect. Before receive
	// returns this error, receive asks for the dial that restores the
	// connection and waits for that dial.
	errPubSubNoConn pubSubError = "redis: pubsub: connection is not available"

	// errConnUnusable is the reconnect reason when the manager retires
	// the shared connection. The manager retires a connection that the
	// pool reports as unusable. The manager also retires a connection
	// when the ShouldReplaceConn hook of the owner returns true.
	// The hook of a client returns true after a maintenance notification
	// marks the connection for a handoff.
	errConnUnusable pubSubError = "redis: pubsub: connection is not usable"

	// errDialPanic wraps a panic raised while dialing the shared
	// connection (e.g. in an OnConnect hook).
	errDialPanic pubSubError = "redis: pubsub: dial panicked"

	// errReAuthRESP2 is the reconnect reason when new credentials arrive
	// for a RESP2 connection: it cannot run AUTH while subscribed, so the
	// replacement authenticates when it is dialed.
	errReAuthRESP2 pubSubError = "redis: pubsub: credentials changed on a RESP2 connection"

	// errPingTimeout is the reconnect reason when no frame arrived
	// within PingTimeout after the health check wrote a PING. Replies
	// on a connection are ordered, so any frame proves that the
	// connection works. The server is unresponsive, or the socket has
	// failed without reporting an error.
	errPingTimeout pubSubError = "redis: pubsub: health-check ping got no reply in time"

	// errPingNotSent is the health probe's "no verdict": the manager
	// lock stayed busy (a stalled write) for the whole PingTimeout, so
	// the PING was never written and the connection is neither known
	// good nor bad. The health checker skips that tick.
	errPingNotSent pubSubError = "redis: pubsub: health-check ping not sent: manager busy"

	// Subscribe-argument validation, one per namespace. Exported so the
	// root package's client-level validation (e.g. Ring, which must pick
	// a shard before it can delegate) returns the same error values.
	ErrNoChannels      pubSubError = "redis: pubsub: at least one channel is required"
	ErrNoPatterns      pubSubError = "redis: pubsub: at least one pattern is required"
	ErrNoShardChannels pubSubError = "redis: pubsub: at least one shard channel is required"

	// ErrClientSetNameSubscribed is ClientSetName on a RESP2 shared
	// connection that is subscribed: the server refuses CLIENT SETNAME
	// there. Options.ClientName names the connection when it is dialed.
	ErrClientSetNameSubscribed pubSubError = "redis: pubsub: CLIENT SETNAME is not allowed on a subscribed RESP2 connection (use Options.ClientName)"

	// parsePubSubMessage returns an error that wraps
	// errUnsupportedMessage when it cannot parse a frame. The message
	// of that error contains the frame kind or the frame.
	// parsePubSubMessage returns an error that wraps
	// errUnsupportedPayload when a message has a payload of an
	// unsupported type. The message of that error contains the Go type
	// of the payload.
	errUnsupportedMessage pubSubError = "redis: pubsub: unsupported message"
	errUnsupportedPayload pubSubError = "redis: pubsub: unsupported message payload"
)
