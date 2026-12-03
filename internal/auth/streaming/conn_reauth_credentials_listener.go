package streaming

import (
	"context"

	"github.com/redis/go-redis/v9/auth"
	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/pool"
)

// ConnReAuthCredentialsListener is a credentials listener for a specific connection
// that triggers re-authentication when credentials change.
//
// This listener implements the auth.CredentialsListener interface and is subscribed
// to a StreamingCredentialsProvider. When new credentials are received via OnNext,
// it marks the connection for re-authentication through the manager.
//
// The re-authentication is always performed asynchronously to avoid blocking the
// credentials provider and to prevent potential deadlocks with the pool semaphore.
// The actual re-auth happens when the connection is returned to the pool in an idle state.
//
// Lifecycle:
//   - Created during connection initialization via Manager.Listener()
//   - Subscribed to the StreamingCredentialsProvider
//   - Receives credential updates via OnNext()
//   - Cleaned up when connection is removed from pool via Manager.RemoveListener()
type ConnReAuthCredentialsListener struct {
	// reAuth is the function to re-authenticate the connection with new credentials
	reAuth func(conn *pool.Conn, credentials auth.Credentials) error

	// onErr is the function to call when re-authentication or acquisition fails
	onErr func(conn *pool.Conn, err error)

	// conn is the connection this listener is associated with
	conn *pool.Conn

	// manager is the streaming credentials manager for coordinating re-auth
	manager *Manager
}

// OnNext is called when new credentials are received from the StreamingCredentialsProvider.
//
// This method marks the connection for asynchronous re-authentication. The actual
// re-authentication happens in the background when the connection is returned to the
// pool and is in an idle state.
//
// Asynchronous re-auth is used to:
//   - Avoid blocking the credentials provider's notification goroutine
//   - Prevent deadlocks with the pool's semaphore (especially with small pool sizes)
//   - Ensure re-auth happens when the connection is safe to use (not processing commands)
//
// The reAuthFn callback receives:
//   - nil if the connection was successfully acquired for re-auth
//   - error if acquisition timed out or failed
//
// Thread-safe: Called by the credentials provider's notification goroutine.
func (c *ConnReAuthCredentialsListener) OnNext(credentials auth.Credentials) {
	if c.conn == nil || c.conn.IsClosed() || c.manager == nil || c.reAuth == nil {
		return
	}

	// Always use async reauth to avoid complex pool semaphore issues
	// The synchronous path can cause deadlocks in the pool's semaphore mechanism
	// when called from the Subscribe goroutine, especially with small pool sizes.
	// The connection pool hook will re-authenticate the connection when it is
	// returned to the pool in a clean, idle state.
	c.manager.MarkForReAuth(c.conn, func(err error) {
		// err is from connection acquisition (timeout, etc.)
		if err != nil {
			c.onReAuthErr(err)
			return
		}
		// err is from reauth command execution
		err = c.reAuth(c.conn, credentials)
		if err != nil {
			c.onReAuthErr(err)
			return
		}
	})
}

// OnError is called by the StreamingCredentialsProvider when an error occurs
// while acquiring or refreshing credentials (for example, a transient token
// endpoint outage).
//
// A provider error says nothing about the health or current authentication
// state of the Redis connection: Redis has not rejected any command or
// credential. Log the error and keep the connection open so in-flight and
// subsequent commands can continue using its valid credentials.
//
// Thread-safe: Called by the credentials provider's notification goroutine.
func (c *ConnReAuthCredentialsListener) OnError(err error) {
	if err == nil {
		return
	}

	internal.Logger.Printf(context.Background(), "redis: credentials provider error: %v", err)
}

// onReAuthErr is called when the re-auth process fails, either because
// connection acquisition timed out or because the AUTH command failed.
//
// The error is delegated to the onErr callback provided during listener creation.
//
// Thread-safe: Called by the re-auth worker.
func (c *ConnReAuthCredentialsListener) onReAuthErr(err error) {
	if c.onErr == nil {
		return
	}

	c.onErr(c.conn, err)
}

// Ensure ConnReAuthCredentialsListener implements the CredentialsListener interface.
var _ auth.CredentialsListener = (*ConnReAuthCredentialsListener)(nil)
