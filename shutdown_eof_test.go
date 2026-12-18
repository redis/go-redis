package redis

import (
	"context"
	"net"
	"testing"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// A server that executes SHUTDOWN closes the connection without a reply and
// stops listening. Shutdown must report that as success.
func TestShutdownServerQuit(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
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
				case "shutdown":
					// Quit: stop listening and drop the connection.
					_ = ln.Close()
					_ = netConn.Close()
					return ""
				default:
					return "+OK\r\n"
				}
			})
		}
	}()

	client := NewClient(&Options{
		Addr:            ln.Addr().String(),
		Protocol:        3,
		DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	t.Cleanup(func() { _ = client.Close() })

	if err := client.Shutdown(context.Background()).Err(); err != nil {
		t.Fatalf("Shutdown on a server that quit: got %v, want nil", err)
	}
}
