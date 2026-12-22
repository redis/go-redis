package redis

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// addrConn is an in-memory connection that reports the address it was dialed with.
type addrConn struct {
	net.Conn
	addr net.TCPAddr
}

func (c *addrConn) RemoteAddr() net.Addr { return &c.addr }

// If the host of the old master is lost or cut off, its Pub/Sub connections stay
// open and silent. Only the switch announced by Sentinel can move a subscriber.
func TestFailoverClientPubSubFollowsMaster(t *testing.T) {
	const (
		oldMaster = 6379
		newMaster = 6380
		replica   = 6381
	)
	for _, tc := range []struct {
		name        string
		replicaOnly bool
		wantDials   int32
	}{
		{name: "master", wantDials: 2},
		{name: "replica only", replicaOnly: true, wantDials: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var master, dials atomic.Int32
			master.Store(oldMaster)
			switched := make(chan struct{})

			serve := func(conn net.Conn, port int) {
				defer conn.Close()
				reader := proto.NewReader(conn)
				for {
					args, err := reader.ReadSlice()
					if err != nil {
						return
					}
					reply := "+OK\r\n"
					switch args[0] {
					case "hello":
						reply = "-ERR unknown command 'hello'\r\n"
					case "sentinel":
						switch args[1] {
						case "get-master-addr-by-name":
							reply = fmt.Sprintf("*2\r\n+127.0.0.1\r\n+%d\r\n", master.Load())
						case "replicas":
							reply = fmt.Sprintf("*1\r\n*6\r\n+ip\r\n+127.0.0.1\r\n+port\r\n+%d\r\n+flags\r\n+slave\r\n", replica)
						default:
							reply = "*0\r\n"
						}
					case "subscribe":
						reply = ""
						for i, channel := range args[1:] {
							reply += fmt.Sprintf("*3\r\n+subscribe\r\n+%s\r\n:%d\r\n", channel, i+1)
						}
						if args[1] == "+switch-master" {
							if _, err := io.WriteString(conn, reply); err != nil {
								return
							}
							<-switched
							reply = fmt.Sprintf("*3\r\n+message\r\n++switch-master\r\n+mymaster 127.0.0.1 %d 127.0.0.1 %d\r\n", oldMaster, newMaster)
						} else if port == newMaster {
							reply += "*3\r\n+message\r\n+news\r\n+hello\r\n"
						}
					}
					if _, err := io.WriteString(conn, reply); err != nil {
						return
					}
				}
			}

			client := NewFailoverClient(&FailoverOptions{
				MasterName:      "mymaster",
				SentinelAddrs:   []string{"127.0.0.1:26379"},
				ReplicaOnly:     tc.replicaOnly,
				DisableIdentity: true,
				Dialer: func(_ context.Context, _, addr string) (net.Conn, error) {
					tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
					if err != nil {
						return nil, err
					}
					if tcpAddr.Port != 26379 {
						dials.Add(1)
					}
					conn, server := net.Pipe()
					go serve(server, tcpAddr.Port)
					return &addrConn{Conn: conn, addr: *tcpAddr}, nil
				},
			})
			t.Cleanup(func() { _ = client.Close() })

			ctx := context.Background()
			pubsub := client.Subscribe(ctx, "news")
			t.Cleanup(func() { _ = pubsub.Close() })
			if _, err := pubsub.Receive(ctx); err != nil {
				t.Fatal(err)
			}

			master.Store(newMaster)
			close(switched)

			if tc.replicaOnly {
				time.Sleep(100 * time.Millisecond)
			} else {
				select {
				case msg := <-pubsub.Channel():
					if msg.Payload != "hello" {
						t.Fatalf("got message %q, want %q", msg.Payload, "hello")
					}
				case <-time.After(2 * time.Second):
					t.Fatal("the subscription stayed on the old master")
				}
			}
			if got := dials.Load(); got != tc.wantDials {
				t.Fatalf("dialed Redis %d times, want %d", got, tc.wantDials)
			}
		})
	}
}
