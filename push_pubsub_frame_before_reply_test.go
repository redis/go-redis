package redis

import (
	"bufio"
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// resp3Hello is the reply to HELLO 3 from the stub server below.
const resp3Hello = "%7\r\n+server\r\n+redis\r\n+version\r\n+7.4.0\r\n+proto\r\n:3\r\n+id\r\n:1\r\n" +
	"+mode\r\n+standalone\r\n+role\r\n+master\r\n+modules\r\n*0\r\n"

// resp3PushFrame returns a RESP3 push (">") whose first element is name.
func resp3PushFrame(name string) string {
	return ">3\r\n$" + strconv.Itoa(len(name)) + "\r\n" + name + "\r\n$2\r\nch\r\n$2\r\nhi\r\n"
}

func readStubCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, n)
	for i := range args {
		header, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(header[1:]))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:size])
	}
	return args, nil
}

// stubClient returns a RESP3 client that is never subscribed. Its in-process
// server answers the first command whose name is verb with a push frame that
// carries push, followed by reply.
func stubClient(t *testing.T, verb, push, reply string) *Client {
	t.Helper()

	return NewClient(&Options{
		Addr:         "stub:6379",
		Protocol:     3,
		MaxRetries:   -1,
		PoolSize:     1,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			server, client := net.Pipe()
			go func() {
				defer server.Close()
				_ = server.SetDeadline(time.Now().Add(10 * time.Second))
				r := bufio.NewReader(server)
				served := false
				for {
					args, err := readStubCommand(r)
					if err != nil {
						return
					}
					out := "+OK\r\n"
					switch {
					case strings.EqualFold(args[0], "hello"):
						out = resp3Hello
					case strings.EqualFold(args[0], verb) && !served:
						served = true
						out = resp3PushFrame(push) + reply
					}
					if _, err := server.Write([]byte(out)); err != nil {
						return
					}
				}
			}()
			return client, nil
		},
	})
}

// A raw SUBSCRIBE sent through the command path gets its acknowledgement as a
// push frame, and nothing after it. The processor must leave that frame in the
// reader, or the command blocks until the read timeout.
func TestRawSubscribeStillGetsItsAck(t *testing.T) {
	ack := ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n"
	client := stubClient(t, "SUBSCRIBE", "subscribe", ack)
	defer client.Close()

	res, err := client.Do(context.Background(), "SUBSCRIBE", "ch").Result()
	if err != nil {
		t.Fatalf("Do(SUBSCRIBE) error: %v", err)
	}
	arr, ok := res.([]interface{})
	if !ok || len(arr) != 3 || arr[0] != "subscribe" {
		t.Fatalf("Do(SUBSCRIBE) = %#v, want the subscribe acknowledgement", res)
	}
}

// A pub/sub push frame that arrives on a client connection that never
// subscribed must not be read as the reply to the next command. Before the fix
// it was, so a server error looked like a success (#4588).
func TestPubSubPushFrameIsNotACommandReply(t *testing.T) {
	ctx := context.Background()

	for _, push := range []string{"message", "invalidate"} {
		t.Run(push+" masks a server error", func(t *testing.T) {
			client := stubClient(t, "SET", push, "-ERR denied by server\r\n")
			defer client.Close()

			cmd := client.Do(ctx, "SET", "k", "v")
			if cmd.Err() == nil {
				t.Fatalf("Do() reported no error, got value %#v", cmd.Val())
			}
			if cmd.Err().Error() != "ERR denied by server" {
				t.Fatalf("Do() error = %v, want ERR denied by server", cmd.Err())
			}
		})

		t.Run(push+" breaks a typed reply", func(t *testing.T) {
			client := stubClient(t, "GET", push, "$1\r\nv\r\n")
			defer client.Close()

			got, err := client.Get(ctx, "k").Result()
			if err != nil {
				t.Fatalf("Get() error: %v", err)
			}
			if got != "v" {
				t.Fatalf("Get() = %q, want %q", got, "v")
			}
		})
	}
}
