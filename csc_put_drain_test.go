package redis

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// TestCSCReadYourWritesAfterSet covers the invalidation for a client's own
// write. Redis sends it right behind the reply, so both land in the reader
// buffer in one socket read. Releasing the connection must apply it, otherwise
// the next GET on the same goroutine is served the pre-write value from cache.
func TestCSCReadYourWritesAfterSet(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var written atomic.Bool
	go func() {
		for {
			netConn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveTestRESPConn(netConn, func(command string) string {
				switch command {
				case "hello":
					return "%0\r\n"
				case "get":
					if written.Load() {
						return "$3\r\nnew\r\n"
					}
					return "$3\r\nold\r\n"
				case "set":
					written.Store(true)
					return "+OK\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
				default:
					return "+OK\r\n"
				}
			})
		}
	}()

	client := NewClient(&Options{
		Addr:            ln.Addr().String(),
		Protocol:        3,
		PoolSize:        1,
		MaxRetries:      -1,
		DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
		// Keep the background drainer out of the way: the release path alone
		// must apply an invalidation it already holds.
		ClientSideCacheConfig: &ClientSideCacheConfig{MaxEntries: 16, DrainInterval: time.Hour},
	})
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	if got, err := client.Get(ctx, "k").Result(); err != nil || got != "old" {
		t.Fatalf("first GET: got %q, %v; want old", got, err)
	}
	if err := client.Set(ctx, "k", "new", 0).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	if got, err := client.Get(ctx, "k").Result(); err != nil || got != "new" {
		t.Fatalf("GET after SET: got %q, %v; want new", got, err)
	}
}
