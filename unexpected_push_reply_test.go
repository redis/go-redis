package redis

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// TestRESP3UnexpectedPubSubPushDoesNotShiftReply reproduces issue #4588: a
// RESP3 "message" push arriving ahead of a command reply on an ordinary (non
// subscribed) connection must not be left for the command's reply read. The
// "invalidate" push is the control: it is not a pub/sub-named push and was
// already consumed before the reply.
func TestRESP3UnexpectedPubSubPushDoesNotShiftReply(t *testing.T) {
	pushes := []struct {
		name  string
		frame string
	}{
		{
			name:  "message",
			frame: ">3\r\n$7\r\nmessage\r\n$7\r\nchannel\r\n$5\r\nhello\r\n",
		},
		{
			name:  "invalidate",
			frame: ">2\r\n$10\r\ninvalidate\r\n$1\r\nk\r\n",
		},
	}

	for _, push := range pushes {
		t.Run(push.name+"/typed_get", func(t *testing.T) {
			client := newUnexpectedPushTestClient(t, push.frame)
			defer client.Close()

			val, err := client.Get(context.Background(), "k").Result()
			if err != nil {
				t.Fatalf("GET returned error: %v", err)
			}
			if val != "value" {
				t.Fatalf("GET value = %q, want %q", val, "value")
			}
		})

		t.Run(push.name+"/generic_do_error_reply", func(t *testing.T) {
			client := newUnexpectedPushTestClient(t, push.frame)
			defer client.Close()

			cmd := client.Do(context.Background(), "SET", "k", "v")
			if cmd.Err() == nil {
				t.Fatalf("SET reply error = nil, value = %#v; want ERR denied by server", cmd.Val())
			}
			if !strings.Contains(cmd.Err().Error(), "ERR denied by server") {
				t.Fatalf("SET reply error = %v, want ERR denied by server", cmd.Err())
			}
		})
	}
}

func newUnexpectedPushTestClient(t *testing.T, pushFrame string) *Client {
	t.Helper()
	dial := func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serveTestRESPConn(server, func(command string) string {
			switch command {
			case "hello":
				return "%0\r\n"
			case "get":
				return pushFrame + "$5\r\nvalue\r\n"
			case "set":
				return pushFrame + "-ERR denied by server\r\n"
			default:
				return "+OK\r\n"
			}
		})
		return client, nil
	}
	return NewClient(&Options{
		Addr:            "stub:6379",
		Dialer:          dial,
		Protocol:        3,
		DisableIdentity: true,
		MaxRetries:      -1,
		ReadTimeout:     2 * time.Second,
		WriteTimeout:    2 * time.Second,
	})
}
