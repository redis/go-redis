package redis

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// newBlockingStub answers BLPOP and EXEC only after delay, past the clients'
// ReadTimeout.
func newBlockingStub(delay time.Duration) *stubServer {
	return newStubServer(func(cmd []string) string {
		switch strings.ToLower(cmd[0]) {
		case "hello":
			return "*4\r\n$6\r\nserver\r\n$5\r\nredis\r\n$5\r\nproto\r\n:2\r\n"
		case "incr":
			return ":1\r\n"
		case "blpop":
			time.Sleep(delay)
			return "*-1\r\n"
		case "exec":
			time.Sleep(delay)
			return "*1\r\n*-1\r\n"
		default:
			return "+OK\r\n"
		}
	})
}

func (s *stubServer) count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, cmd := range s.seen {
		if strings.EqualFold(cmd[0], name) {
			n++
		}
	}
	return n
}

// A blocking command in a pipeline must get its own timeout, as it does when
// called directly. Cutting it off at ReadTimeout also replays the whole batch.
func TestPipelineBlockingCommandTimeout(t *testing.T) {
	const readTimeout = 100 * time.Millisecond

	clients := map[string]func(*stubServer) UniversalClient{
		"client": func(stub *stubServer) UniversalClient {
			return NewClient(&Options{
				Addr:            "stub:6379",
				Dialer:          stub.dialer(),
				Protocol:        2,
				ReadTimeout:     readTimeout,
				DisableIdentity: true,
			})
		},
		"cluster": func(stub *stubServer) UniversalClient {
			return NewClusterClient(&ClusterOptions{
				Dialer:          stub.dialer(),
				Protocol:        2,
				ReadTimeout:     readTimeout,
				DisableIdentity: true,
				ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
					return []ClusterSlot{{End: 16383, Nodes: []ClusterNode{{Addr: "stub:6379"}}}}, nil
				},
			})
		},
	}
	for name, newClient := range clients {
		t.Run(name, func(t *testing.T) {
			stub := newBlockingStub(4 * readTimeout)
			rdb := newClient(stub)
			defer rdb.Close()

			ctx := context.Background()
			pipe := rdb.Pipeline()
			incr := pipe.Incr(ctx, "{q}n")
			blpop := pipe.BLPop(ctx, 4*readTimeout, "{q}")
			if _, err := pipe.Exec(ctx); err != Nil {
				t.Errorf("Exec: got %v, want %v", err, Nil)
			}
			if err := blpop.Err(); err != Nil {
				t.Errorf("BLPOP: got %v, want %v", err, Nil)
			}
			if n, err := incr.Result(); n != 1 || err != nil {
				t.Errorf("INCR: got %d, %v, want 1, nil", n, err)
			}
			if n := stub.count("incr"); n != 1 {
				t.Errorf("INCR reached the server %d times, want 1", n)
			}
		})

		// Nothing blocks inside MULTI/EXEC, so a stalled server is still
		// detected after ReadTimeout.
		t.Run(name+" tx", func(t *testing.T) {
			stub := newBlockingStub(4 * readTimeout)
			rdb := newClient(stub)
			defer rdb.Close()

			ctx := context.Background()
			_, err := rdb.TxPipelined(ctx, func(pipe Pipeliner) error {
				pipe.BLPop(ctx, time.Minute, "{q}")
				return nil
			})
			var netErr net.Error
			if !errors.As(err, &netErr) || !netErr.Timeout() {
				t.Errorf("TxPipelined: got %v, want a timeout", err)
			}
		})
	}
}

func TestPipelineReadTimeout(t *testing.T) {
	ctx := context.Background()
	block := func(timeouts ...time.Duration) []Cmder {
		cmds := []Cmder{NewIntCmd(ctx, "incr", "n")}
		for _, timeout := range timeouts {
			cmd := NewStringSliceCmd(ctx, "blpop", "q", timeout.Seconds())
			cmd.setReadTimeout(timeout)
			cmds = append(cmds, cmd)
		}
		return cmds
	}

	tests := []struct {
		name        string
		readTimeout time.Duration
		cmds        []Cmder
		want        time.Duration
	}{
		{"no blocking command", time.Second, block(), time.Second},
		{"one", time.Second, block(3 * time.Second), 14 * time.Second},
		{"blocks add up", time.Second, block(3*time.Second, 4*time.Second), 18 * time.Second},
		{"blocks forever", time.Second, block(0), time.Second},
		{"one of two blocks forever", time.Second, block(3*time.Second, 0), 14 * time.Second},
		{"no read timeout", 0, block(3 * time.Second), 0},
		{"deadlines disabled", -1, block(3 * time.Second), -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := pipelineReadTimeout(tt.readTimeout, tt.cmds); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}
