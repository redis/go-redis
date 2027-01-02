package redis

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestSentinelMalformedMasterAddrReply(t *testing.T) {
	t.Run("discovery returns error on short replies without panicking", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			reply string
		}{
			{name: "empty array", reply: "*0\r\n"},
			{name: "single element", reply: "*1\r\n+127.0.0.1\r\n"},
			{name: "empty host", reply: "*2\r\n+\r\n+6379\r\n"},
			{name: "empty port", reply: "*2\r\n+127.0.0.1\r\n+\r\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var servers sync.WaitGroup
				t.Cleanup(servers.Wait)

				dial := func(_ context.Context, _, _ string) (net.Conn, error) {
					client, server := net.Pipe()
					servers.Add(1)
					go func() {
						defer servers.Done()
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
							case "sentinel":
								if len(args) > 1 && args[1] == "get-master-addr-by-name" {
									reply = tc.reply
								} else {
									reply = "*0\r\n"
								}
							}
							if _, err := io.WriteString(server, reply); err != nil {
								return
							}
						}
					}()
					return client, nil
				}

				f := &sentinelFailover{
					opt: &FailoverOptions{
						MasterName: "mymaster", Dialer: dial, PoolSize: 1,
						MaxRetries: -1, DisableIdentity: true,
						ReadTimeout: time.Second, WriteTimeout: time.Second,
					},
					sentinelAddrs: []string{"bad:26379"},
				}
				t.Cleanup(func() { _ = f.Close() })

				addr, err := f.MasterAddr(context.Background())
				if err == nil {
					t.Fatalf("MasterAddr() = %q, nil; want error for malformed reply %q", addr, tc.reply)
				}
			})
		}
	})

	t.Run("discovery falls back to healthy sentinel when another sends short reply", func(t *testing.T) {
		var servers sync.WaitGroup
		t.Cleanup(servers.Wait)

		dial := func(_ context.Context, _, addr string) (net.Conn, error) {
			client, server := net.Pipe()
			servers.Add(1)
			go func() {
				defer servers.Done()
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
					case "sentinel":
						reply = "*0\r\n"
						if len(args) > 1 && args[1] == "get-master-addr-by-name" && addr == "good:26379" {
							reply = "*2\r\n+127.0.0.1\r\n+6379\r\n"
						}
					case "subscribe":
						reply = ""
						for i, ch := range args[1:] {
							reply += fmt.Sprintf("*3\r\n+subscribe\r\n+%s\r\n:%d\r\n", ch, i+1)
						}
					}
					if _, err := io.WriteString(server, reply); err != nil {
						return
					}
				}
			}()
			return client, nil
		}

		f := &sentinelFailover{
			opt: &FailoverOptions{
				MasterName: "mymaster", Dialer: dial, PoolSize: 1,
				MaxRetries: -1, DisableIdentity: true,
				ReadTimeout: time.Second, WriteTimeout: time.Second,
			},
			sentinelAddrs: []string{"bad:26379", "good:26379"},
		}
		t.Cleanup(func() { _ = f.Close() })

		got, err := f.MasterAddr(context.Background())
		if err != nil {
			t.Fatalf("MasterAddr() unexpected error: %v", err)
		}
		if got != "127.0.0.1:6379" {
			t.Fatalf("MasterAddr() = %q, want %q", got, "127.0.0.1:6379")
		}
	})

	t.Run("cached sentinel short reply fails over without panicking", func(t *testing.T) {
		var servers sync.WaitGroup
		t.Cleanup(servers.Wait)
		var firstCorrupt atomic.Bool

		dial := func(_ context.Context, _, addr string) (net.Conn, error) {
			client, server := net.Pipe()
			servers.Add(1)
			go func() {
				defer servers.Done()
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
					case "sentinel":
						reply = "*0\r\n"
						if len(args) > 1 && args[1] == "get-master-addr-by-name" {
							switch addr {
							case "first:26379":
								if !firstCorrupt.Load() {
									reply = "*2\r\n+127.0.0.1\r\n+6379\r\n"
								}
							case "second:26379":
								reply = "*2\r\n+127.0.0.2\r\n+6380\r\n"
							}
						}
					case "subscribe":
						reply = ""
						for i, ch := range args[1:] {
							reply += fmt.Sprintf("*3\r\n+subscribe\r\n+%s\r\n:%d\r\n", ch, i+1)
						}
					}
					if _, err := io.WriteString(server, reply); err != nil {
						return
					}
				}
			}()
			return client, nil
		}

		f := &sentinelFailover{
			opt: &FailoverOptions{
				MasterName: "mymaster", Dialer: dial, PoolSize: 1,
				MaxRetries: -1, DisableIdentity: true,
				ReadTimeout: time.Second, WriteTimeout: time.Second,
			},
			sentinelAddrs: []string{"first:26379"},
		}
		t.Cleanup(func() { _ = f.Close() })

		got, err := f.MasterAddr(context.Background())
		if err != nil || got != "127.0.0.1:6379" {
			t.Fatalf("initial MasterAddr() = (%q, %v), want (%q, nil)", got, err, "127.0.0.1:6379")
		}

		// Now the cached sentinel starts returning an empty array while a
		// second sentinel is healthy.
		f.mu.Lock()
		f.sentinelAddrs = append(f.sentinelAddrs, "second:26379")
		f.mu.Unlock()
		firstCorrupt.Store(true)

		got, err = f.MasterAddr(context.Background())
		if err != nil || got != "127.0.0.2:6380" {
			t.Fatalf("failover MasterAddr() = (%q, %v), want (%q, nil)", got, err, "127.0.0.2:6380")
		}
	})
}

func TestSentinelMalformedSwitchMasterPayload(t *testing.T) {
	var servers sync.WaitGroup
	t.Cleanup(servers.Wait)

	dial := func(_ context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		servers.Add(1)
		go func() {
			defer servers.Done()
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
				case "sentinel":
					reply = "*0\r\n"
					if len(args) > 1 && args[1] == "get-master-addr-by-name" {
						reply = "*2\r\n+127.0.0.1\r\n+6379\r\n"
					}
				case "subscribe":
					reply = ""
					for i, ch := range args[1:] {
						reply += fmt.Sprintf("*3\r\n+subscribe\r\n+%s\r\n:%d\r\n", ch, i+1)
					}
					// Send truncated and empty-address +switch-master messages before
					// a valid one; listener must ignore malformed payloads without
					// panicking and still process the valid failover.
					reply += "*3\r\n+message\r\n++switch-master\r\n+mymaster 127.0.0.1 6379\r\n"
					reply += "*3\r\n+message\r\n++switch-master\r\n+mymaster 127.0.0.1 6379  \r\n"
					reply += "*3\r\n+message\r\n++switch-master\r\n+mymaster 127.0.0.1 6379 127.0.0.2 6380\r\n"
				}
				if _, err := io.WriteString(server, reply); err != nil {
					return
				}
			}
		}()
		return client, nil
	}

	failoverCh := make(chan string, 4)
	f := &sentinelFailover{
		opt: &FailoverOptions{
			MasterName: "mymaster", Dialer: dial, PoolSize: 1,
			MaxRetries: -1, DisableIdentity: true,
			ReadTimeout: time.Second, WriteTimeout: time.Second,
		},
		sentinelAddrs: []string{"sentinel:26379"},
		onFailover: func(_ context.Context, addr string) {
			failoverCh <- addr
		},
	}
	t.Cleanup(func() { _ = f.Close() })

	if _, err := f.MasterAddr(context.Background()); err != nil {
		t.Fatalf("MasterAddr() unexpected error: %v", err)
	}

	select {
	case addr := <-failoverCh:
		if addr != "127.0.0.2:6380" {
			t.Fatalf("onFailover addr = %q, want %q", addr, "127.0.0.2:6380")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for valid +switch-master after malformed payloads")
	}
}
