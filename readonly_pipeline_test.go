package redis_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// failoverServer is one address with two servers behind it, like a DNS name, a
// Kubernetes Service or a TCP proxy. After the failover new connections reach
// the new primary, while the open ones still lead to the old primary, which is
// a read-only replica now.
type failoverServer struct {
	addr     string
	failover atomic.Bool
	replica  atomic.Bool  // new connections reach a replica as well
	conns    atomic.Int64 // accepted connections
	refused  atomic.Int64 // READONLY replies
}

func newFailoverServer(t *testing.T) *failoverServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	s := &failoverServer{addr: ln.Addr().String()}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.conns.Add(1)
			go s.serve(conn, !s.failover.Load())
		}
	}()
	return s
}

func (s *failoverServer) serve(conn net.Conn, oldPrimary bool) {
	defer conn.Close()
	rd := bufio.NewReader(conn)
	var multi, aborted bool
	var queued int
	for {
		args, err := readRESPCommand(rd)
		if err != nil {
			return
		}
		var reply string
		switch strings.ToUpper(args[0]) {
		case "MULTI":
			multi, aborted, queued = true, false, 0
			reply = "+OK\r\n"
		case "EXEC":
			multi = false
			reply = fmt.Sprintf("*%d\r\n%s", queued, strings.Repeat("+OK\r\n", queued))
			if aborted {
				reply = "-EXECABORT Transaction discarded because of previous errors.\r\n"
			}
		case "WATCH", "UNWATCH":
			reply = "+OK\r\n"
		case "GET", "SET":
			reply = "+OK\r\n"
			if args[0] == "set" && (s.replica.Load() || oldPrimary && s.failover.Load()) {
				reply = "-READONLY You can't write against a read only replica.\r\n"
				aborted = true
				s.refused.Add(1)
			} else if multi {
				queued++
				reply = "+QUEUED\r\n"
			}
		default:
			reply = "-ERR unknown command '" + args[0] + "'\r\n"
		}
		if _, err := io.WriteString(conn, reply); err != nil {
			return
		}
	}
}

func getAndSet(pipe redis.Pipeliner) error {
	ctx := context.Background()
	pipe.Get(ctx, "k")
	pipe.Set(ctx, "k", "v", 0)
	return nil
}

// TestPipelineReadOnlyDropsConn checks that a pipeline or a transaction refused
// with READONLY drops its connection, as a single command does (#790). The error
// the connection is released with does not show it: that is the error of the
// first command, a read here, or EXECABORT for a transaction, or nil in a cluster.
func TestPipelineReadOnlyDropsConn(t *testing.T) {
	ctx := context.Background()
	clients := map[string]func(addr string) redis.UniversalClient{
		"Client": func(addr string) redis.UniversalClient {
			return redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, DisableIdentity: true})
		},
		"ClusterClient": func(addr string) redis.UniversalClient {
			return redis.NewClusterClient(&redis.ClusterOptions{
				Protocol:        2,
				DisableIdentity: true,
				ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
					return []redis.ClusterSlot{{End: 16383, Nodes: []redis.ClusterNode{{Addr: addr}}}}, nil
				},
			})
		},
	}
	calls := map[string]func(redis.UniversalClient) error{
		"Pipelined": func(c redis.UniversalClient) error {
			_, err := c.Pipelined(ctx, getAndSet)
			return err
		},
		"TxPipelined": func(c redis.UniversalClient) error {
			_, err := c.TxPipelined(ctx, getAndSet)
			return err
		},
		"Watch": func(c redis.UniversalClient) error {
			return c.Watch(ctx, func(tx *redis.Tx) error {
				_, err := tx.TxPipelined(ctx, getAndSet)
				return err
			}, "k")
		},
	}
	for clientName, newClient := range clients {
		for callName, call := range calls {
			t.Run(clientName+"/"+callName, func(t *testing.T) {
				server := newFailoverServer(t)
				client := newClient(server.addr)
				defer client.Close()

				if err := call(client); err != nil {
					t.Fatalf("before the failover: %v", err)
				}
				server.failover.Store(true)
				_ = call(client) // refused by the old primary
				if server.refused.Load() == 0 {
					t.Fatal("no READONLY reply after the failover")
				}
				if err := call(client); err != nil {
					t.Fatalf("second call after the failover: %v; the connection to the old primary was reused", err)
				}
			})
		}
	}
}

// TestFullDuplexReadOnlyDropsConn is the same check for a full-duplex engine,
// which drops the connection when its session ends (FullDuplexMaxHold).
func TestFullDuplexReadOnlyDropsConn(t *testing.T) {
	ctx := context.Background()
	server := newFailoverServer(t)
	client := redis.NewClient(&redis.Options{Addr: server.addr, Protocol: 2, DisableIdentity: true})
	defer client.Close()
	ap, err := client.AutoPipelineWithOptions(&redis.AutoPipelineOptions{
		FullDuplex:        true,
		FullDuplexMaxHold: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("AutoPipelineWithOptions: %v", err)
	}
	defer ap.Close()

	if _, err := ap.Pipelined(ctx, getAndSet); err != nil {
		t.Fatalf("before the failover: %v", err)
	}
	server.failover.Store(true)
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(time.Millisecond) {
		_, err := ap.Pipelined(ctx, getAndSet)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("still failing 3s after the failover: %v", err)
		}
	}
}

// TestOnConnectReadOnlyKeepsConn checks that a batch refused in OnConnect does
// not cost the new connection when OnConnect returns no error, as with a single
// command there. A client of a replica may load its functions this way.
func TestOnConnectReadOnlyKeepsConn(t *testing.T) {
	ctx := context.Background()
	server := newFailoverServer(t)
	server.replica.Store(true)
	client := redis.NewClient(&redis.Options{
		Addr:            server.addr,
		Protocol:        2,
		DisableIdentity: true,
		OnConnect: func(ctx context.Context, cn *redis.Conn) error {
			_, _ = cn.Pipelined(ctx, getAndSet)
			_, _ = cn.TxPipelined(ctx, getAndSet)
			return nil
		},
	})
	defer client.Close()

	for i := 0; i < 3; i++ {
		if err := client.Watch(ctx, func(tx *redis.Tx) error { return tx.Get(ctx, "k").Err() }, "k"); err != nil {
			t.Fatalf("Watch: %v", err)
		}
	}
	if refused, conns := server.refused.Load(), server.conns.Load(); refused == 0 || conns != 1 {
		t.Fatalf("%d READONLY replies and %d connections, want some replies and 1 connection", refused, conns)
	}
}
