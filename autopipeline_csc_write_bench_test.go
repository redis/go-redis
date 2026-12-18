package redis

import (
	"context"
	"net"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// BenchmarkAPCSCWriteCost measures the AP write path with CSC off and on:
// 100% SETs to keys that are not cached (the write-cost gate).
// It uses only public API so the same file runs on master for the baseline.
// It needs redis-server in PATH; a private server is started (foreground,
// no persistence).
func BenchmarkAPCSCWriteCost(b *testing.B) {
	addr := benchRedisServer(b)
	for _, csc := range []bool{false, true} {
		for _, fd := range []bool{false, true} {
			name := "csc=off"
			if csc {
				name = "csc=on"
			}
			if fd {
				name += "/FD"
			} else {
				name += "/HD"
			}
			b.Run(name, func(b *testing.B) {
				opt := &Options{
					Addr: addr, Protocol: 3, DisableIdentity: true, PoolSize: 16,
					MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				}
				if csc {
					opt.ClientSideCacheConfig = &ClientSideCacheConfig{MaxEntries: 1 << 16}
				}
				c := NewClient(opt)
				defer c.Close()
				ap, err := c.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: fd})
				if err != nil {
					b.Fatal(err)
				}
				defer ap.Close()
				ctx := context.Background()
				keys := make([]string, 4096)
				for i := range keys {
					keys[i] = "wc:" + strconv.Itoa(i)
				}
				var next atomic.Uint64
				before := benchBarrierRegistrations(c)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						k := keys[next.Add(1)%uint64(len(keys))]
						if err := ap.Set(ctx, k, "v", 0).Err(); err != nil {
							b.Error(err)
							return
						}
					}
				})
				b.StopTimer()
				// before < 0: the baseline tree has no barrier to count.
				if csc && before >= 0 {
					if got := benchBarrierRegistrations(c) - before; got == 0 {
						b.Fatal("CSC on: no write registered")
					} else if got > 0 {
						b.ReportMetric(float64(got)/float64(b.N), "reg/op")
					}
				}
			})
		}
	}
}

func benchRedisServer(b *testing.B) string {
	b.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		b.Skip("no redis-server in PATH")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		b.Skip(err)
	}
	b.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	addr := "127.0.0.1:" + strconv.Itoa(port)
	for deadline := time.Now().Add(5 * time.Second); ; {
		if c, err := net.Dial("tcp", addr); err == nil {
			_ = c.Close()
			return addr
		}
		if time.Now().After(deadline) {
			b.Fatal("redis-server did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
