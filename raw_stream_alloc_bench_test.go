package redis_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"

	redis "github.com/redis/go-redis/v9"
)

func rawStreamBenchmarkEndpoint(b *testing.B, frame []byte) *redis.Client {
	b.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: listener.Addr().String(), Protocol: 3, DisableIdentity: true, PoolSize: 1})
	b.Cleanup(func() { client.Close(); listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "*")))
			if err != nil {
				return
			}
			var command string
			for i := 0; i < n; i++ {
				line, err = r.ReadString('\n')
				if err != nil {
					return
				}
				size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "$")))
				if err != nil {
					return
				}
				arg := make([]byte, size+2)
				if _, err = io.ReadFull(r, arg); err != nil {
					return
				}
				if i == 0 {
					command = string(arg[:size])
				}
			}
			var reply []byte
			switch strings.ToUpper(command) {
			case "HELLO":
				reply = []byte("%1\r\n+proto\r\n:3\r\n")
			case "PING":
				reply = []byte("+PONG\r\n")
			case "FT.AGGREGATE", "FT.CURSOR":
				reply = frame
			default:
				reply = []byte("+OK\r\n")
			}
			if _, err = conn.Write(reply); err != nil {
				return
			}
		}
	}()
	if err := client.Ping(context.Background()).Err(); err != nil {
		b.Fatal(err)
	}
	return client
}

func BenchmarkRawStreamActualTCP(b *testing.B) {
	for _, tc := range []struct {
		name                 string
		values, width, pages int
	}{{"narrow-10000", 30000, 18, 1}, {"wide-10000", 160000, 18, 1}, {"oversized-20MiB", 10000, 2048, 1}, {"single-bulk-20MiB", 1, 20 << 20, 1}, {"multiple-pages", 30000, 18, 4}} {
		b.Run(tc.name, func(b *testing.B) {
			value := strings.Repeat("x", tc.width)
			var frame strings.Builder
			fmt.Fprintf(&frame, "*%d\r\n", tc.values)
			for range tc.values {
				fmt.Fprintf(&frame, "$%d\r\n%s\r\n", len(value), value)
			}
			payload := []byte(frame.String())
			client := rawStreamBenchmarkEndpoint(b, payload)
			ctx := context.Background()
			var dst bytes.Buffer
			dst.Grow(len(payload))
			b.ReportAllocs()
			b.SetBytes(int64(len(payload) * tc.pages))
			b.ResetTimer()
			for b.Loop() {
				for range tc.pages {
					dst.Reset()
					cmd := redis.NewRawWriteToCmd(ctx, &dst, "FT.AGGREGATE", "idx", "*")
					if err := client.Process(ctx, cmd); err != nil {
						b.Fatal(err)
					}
					n, err := cmd.Result()
					if err != nil || n != int64(len(payload)) || !bytes.Equal(dst.Bytes(), payload) {
						b.Fatalf("incomplete frame: n=%d err=%v", n, err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(dst.Cap()), "destination-cap-B")
		})
	}
}
