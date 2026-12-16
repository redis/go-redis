package redis

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// A shard whose pool has reached MaxActiveConns is busy, not down. The default
// heartbeat already treats a pool timeout that way and must do the same for an
// exhausted pool, or a healthy shard is voted out of the ring.
func TestRingDefaultHeartbeatPoolExhausted(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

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
				case "ping":
					return "+PONG\r\n"
				default:
					return "+OK\r\n"
				}
			})
		}
	}()

	client := NewClient(&Options{
		Addr:            ln.Addr().String(),
		Protocol:        3,
		PoolSize:        2,
		MaxActiveConns:  1,
		MaxRetries:      -1,
		DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	if !defaultHeartbeatFn(ctx, client) {
		t.Fatal("heartbeat on an idle shard: got down, want up")
	}

	// Hold the only connection the pool may open.
	held := client.Conn()
	t.Cleanup(func() { _ = held.Close() })
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING on the held conn: %v", err)
	}

	if err := client.Ping(ctx).Err(); !errors.Is(err, ErrPoolExhausted) {
		t.Fatalf("PING on the exhausted pool: got %v, want %v", err, ErrPoolExhausted)
	}
	if !defaultHeartbeatFn(ctx, client) {
		t.Error("heartbeat on a shard with an exhausted pool: got down, want up")
	}
}
