package redis_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/internal/proto"
)

// A server reply to SUBSCRIBE (or another pub/sub message) with a malformed
// array must not panic the client: not on ReceiveTimeout and not on the
// background goroutine behind Channel. See
// https://github.com/redis/go-redis/issues/4640.
func malformedPubSubClient(t *testing.T, frames ...string) *redis.Client {
	t.Helper()
	dial := func(_ context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			reader := proto.NewReader(server)
			for {
				args, err := reader.ReadSlice()
				if err != nil {
					return
				}
				switch args[0] {
				case "hello":
					if _, err := io.WriteString(server, "-ERR unknown command 'hello'\r\n"); err != nil {
						return
					}
				case "subscribe", "psubscribe", "ssubscribe":
					for _, f := range frames {
						if _, err := io.WriteString(server, f); err != nil {
							return
						}
					}
				default:
					if _, err := io.WriteString(server, "+OK\r\n"); err != nil {
						return
					}
				}
			}
		}()
		return client, nil
	}
	client := redis.NewClient(&redis.Options{
		Addr: "stub:6379", Dialer: dial, Protocol: 2, DisableIdentity: true,
		ReadTimeout: time.Second, WriteTimeout: time.Second,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestPubSubMalformedSubscribeReplyReturnsError(t *testing.T) {
	cases := []struct {
		name  string
		reply string
	}{
		{"empty array", "*0\r\n"},
		{"subscribe without channel or count", "*1\r\n$9\r\nsubscribe\r\n"},
		{"subscribe without count", "*2\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n"},
		{"subscribe with non-integer count", "*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n$3\r\nbad\r\n"},
		{"first element not a string", "*1\r\n:42\r\n"},
		{"message missing payload", "*2\r\n$7\r\nmessage\r\n$2\r\nch\r\n"},
		{"message channel not a string", "*3\r\n$7\r\nmessage\r\n:1\r\n$2\r\nhi\r\n"},
		{"message payload array with non-string", "*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n*1\r\n:1\r\n"},
		{"pmessage missing fields", "*3\r\n$8\r\npmessage\r\n$2\r\np*\r\n$2\r\nch\r\n"},
		{"pong missing payload", "*1\r\n$4\r\npong\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := malformedPubSubClient(t, tc.reply)
			ps := client.Subscribe(context.Background(), "ch")
			defer ps.Close()

			if _, err := ps.ReceiveTimeout(context.Background(), time.Second); err == nil {
				t.Fatal("expected an error for a malformed pubsub reply, got nil")
			}
		})
	}
}

// Channel must survive a malformed subscribe reply and deliver the next
// well-formed message instead of crashing the process.
func TestPubSubMalformedSubscribeReplyChannelSurvives(t *testing.T) {
	client := malformedPubSubClient(t,
		"*0\r\n",
		"*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nhi\r\n",
	)
	ps := client.Subscribe(context.Background(), "ch")
	defer ps.Close()

	ch := ps.Channel(redis.WithChannelHealthCheckInterval(0))
	select {
	case msg, ok := <-ch:
		if !ok {
			t.Fatal("message channel closed unexpectedly")
		}
		if msg.Channel != "ch" || msg.Payload != "hi" {
			t.Fatalf("got %#v, want hi on ch", msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message after malformed reply")
	}
}
