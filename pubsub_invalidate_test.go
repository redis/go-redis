package redis

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// With CLIENT TRACKING ... REDIRECT over RESP2, the server sends invalidations
// to the redirect connection as messages on __redis__:invalidate. The payload
// is the array of invalidated keys, or a null when every key is invalidated
// (FLUSHALL, FLUSHDB, a full resync of a replica). The null must reach the
// subscriber: it is the only signal to drop the whole cache.
func TestPubSubTrackingInvalidateAllKeys(t *testing.T) {
	const channel = "__redis__:invalidate"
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
				reply := "+OK\r\n"
				switch args[0] {
				case "hello":
					reply = "-ERR unknown command 'hello'\r\n"
				case "subscribe":
					reply = "*3\r\n$9\r\nsubscribe\r\n$20\r\n" + channel + "\r\n:1\r\n" +
						// SET foo
						"*3\r\n$7\r\nmessage\r\n$20\r\n" + channel + "\r\n*1\r\n$3\r\nfoo\r\n" +
						// FLUSHALL
						"*3\r\n$7\r\nmessage\r\n$20\r\n" + channel + "\r\n$-1\r\n"
				}
				if _, err := io.WriteString(server, reply); err != nil {
					return
				}
			}
		}()
		return client, nil
	}

	client := NewClient(&Options{
		Addr: "stub:6379", Dialer: dial, Protocol: 2, DisableIdentity: true,
		ReadTimeout: time.Second, WriteTimeout: time.Second,
	})
	defer client.Close()

	ctx := context.Background()
	pubsub := client.Subscribe(ctx, channel)
	defer pubsub.Close()

	if _, err := pubsub.ReceiveTimeout(ctx, time.Second); err != nil {
		t.Fatalf("subscribe confirmation: %v", err)
	}

	msg, err := pubsub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("invalidation of foo: %v", err)
	}
	if msg.Channel != channel || len(msg.PayloadSlice) != 1 || msg.PayloadSlice[0] != "foo" {
		t.Fatalf("invalidation of foo: got %#v", msg)
	}

	msg, err = pubsub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("invalidation of all keys: %v", err)
	}
	if msg.Channel != channel || msg.Payload != "" || msg.PayloadSlice != nil {
		t.Fatalf("invalidation of all keys: got %#v", msg)
	}
}
