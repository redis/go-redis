package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestPipelineClientValidationErrorsAreReported is a regression test for
// https://github.com/redis/go-redis/issues/4517. Command builders that reject
// their arguments client-side used to return a command with Err set without
// submitting it to the process hook, so a Pipeline/TxPipeline never saw the
// failure: Exec reported success (and a transaction committed the other
// commands) even though one command was invalid. Such a command must be
// recorded by the pipeline, reported by Exec, and never written to the server.
func TestPipelineClientValidationErrorsAreReported(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("single client short-circuits", func(t *testing.T) {
		stub, rdb := newValidationStubClient(t)
		defer rdb.Close()

		cmd := rdb.SetArgs(ctx, "b", "2", SetArgs{Mode: "IFDEQ"})
		if !errors.Is(cmd.Err(), errZeroMatchDigest) {
			t.Fatalf("SetArgs error = %v, want %v", cmd.Err(), errZeroMatchDigest)
		}
		if sent := stub.sent("set"); len(sent) != 0 {
			t.Fatalf("invalid SET reached the server: %v", sent)
		}
	})

	t.Run("autopipeline short-circuits", func(t *testing.T) {
		stub, rdb := newValidationStubClient(t)
		defer rdb.Close()

		ap, err := rdb.AutoPipeline()
		if err != nil {
			t.Fatalf("AutoPipeline: %v", err)
		}
		defer ap.Close()

		cmd := ap.SetArgs(ctx, "b", "2", SetArgs{Mode: "IFDEQ"})
		if !errors.Is(cmd.Err(), errZeroMatchDigest) {
			t.Fatalf("SetArgs error = %v, want %v", cmd.Err(), errZeroMatchDigest)
		}
		if sent := stub.sent("set"); len(sent) != 0 {
			t.Fatalf("invalid SET reached the server: %v", sent)
		}
	})

	t.Run("pipeline reports error and skips invalid command", func(t *testing.T) {
		stub, rdb := newValidationStubClient(t)
		defer rdb.Close()

		pipe := rdb.Pipeline()
		valid := pipe.Set(ctx, "a", "1", 0)
		invalid := pipe.SetArgs(ctx, "b", "2", SetArgs{Mode: "IFDEQ"})
		cmds, err := pipe.Exec(ctx)

		if !errors.Is(err, errZeroMatchDigest) {
			t.Fatalf("Pipeline.Exec error = %v, want %v", err, errZeroMatchDigest)
		}
		if len(cmds) != 2 {
			t.Fatalf("Exec returned %d commands, want 2", len(cmds))
		}
		if !errors.Is(invalid.Err(), errZeroMatchDigest) {
			t.Fatalf("invalid command error = %v, want %v", invalid.Err(), errZeroMatchDigest)
		}
		if valid.Err() != nil {
			t.Fatalf("valid command error = %v, want nil", valid.Err())
		}
		if sent := stub.sent("set"); len(sent) != 1 || sent[0] != "a" {
			t.Fatalf("server saw SET %v, want only SET a", sent)
		}
	})

	t.Run("transaction aborts without sending anything", func(t *testing.T) {
		stub, rdb := newValidationStubClient(t)
		defer rdb.Close()

		_, err := rdb.TxPipelined(ctx, func(p Pipeliner) error {
			p.Set(ctx, "a", "1", 0)
			p.SetArgs(ctx, "b", "2", SetArgs{Mode: "IFDEQ"})
			return nil
		})
		if !errors.Is(err, errZeroMatchDigest) {
			t.Fatalf("TxPipelined error = %v, want %v", err, errZeroMatchDigest)
		}
		for _, name := range []string{"set", "multi", "exec"} {
			if sent := stub.sent(name); len(sent) != 0 {
				t.Fatalf("transaction command %q reached the server: %v", name, sent)
			}
		}
	})
}

// validationStubServer is a minimal RESP server that records every command it
// receives and answers enough of them for a client to initialize and run SET.
type validationStubServer struct {
	mu   sync.Mutex
	seen [][]string
}

func newValidationStubClient(t *testing.T) (*validationStubServer, *Client) {
	t.Helper()
	stub := &validationStubServer{}
	rdb := NewClient(&Options{
		Addr:            "stub:6379",
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      0,
		DialTimeout:     2 * time.Second,
		ReadTimeout:     2 * time.Second,
		WriteTimeout:    2 * time.Second,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			go stub.serve(server)
			return client, nil
		},
	})
	return stub, rdb
}

func (s *validationStubServer) serve(conn net.Conn) {
	defer conn.Close()
	rd := bufio.NewReader(conn)
	for {
		cmd, err := readValidationRESPArray(rd)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.seen = append(s.seen, cmd)
		s.mu.Unlock()

		var reply string
		switch strings.ToLower(cmd[0]) {
		case "hello":
			reply = "*4\r\n$6\r\nserver\r\n$5\r\nredis\r\n$5\r\nproto\r\n:2\r\n"
		case "set":
			reply = "+OK\r\n"
		case "get":
			reply = "$1\r\nv\r\n"
		case "multi":
			reply = "+OK\r\n"
		case "exec":
			reply = "*1\r\n+OK\r\n"
		default:
			reply = "+OK\r\n"
		}
		if _, err := io.WriteString(conn, reply); err != nil {
			return
		}
	}
}

// sent returns the first argument of every seen command with the given name.
func (s *validationStubServer) sent(name string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, cmd := range s.seen {
		if len(cmd) > 0 && strings.EqualFold(cmd[0], name) {
			if len(cmd) > 1 {
				out = append(out, cmd[1])
			} else {
				out = append(out, "")
			}
		}
	}
	return out
}

func readValidationRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected RESP array header, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if !strings.HasPrefix(hdr, "$") {
			return nil, fmt.Errorf("expected RESP bulk header, got %q", hdr)
		}
		ln, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, ln+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:ln]))
	}
	return args, nil
}
