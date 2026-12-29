package redis_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// TestClusterTxPipelineExecCleanupPoolState verifies that ClusterClient's
// TxPipeline discards connections when EXEC returns a non-EXECABORT Redis
// error (which can leave MULTI active on the server), while preserving
// connection reuse when EXEC clears transaction state (Nil / EXECABORT).
func TestClusterTxPipelineExecCleanupPoolState(t *testing.T) {
	for _, tc := range []struct {
		name             string
		execReply        string
		wantErr          string
		pipelinePoolSize int
		maxRedirects     int
		wantDiscard      bool
		retrySucceeds    bool
		followUpPipeline bool
	}{
		{
			name:             "refused EXEC (NOPERM) shared pool",
			execReply:        "-NOPERM exec refused\r\n",
			wantErr:          "NOPERM exec refused",
			pipelinePoolSize: -1,
			maxRedirects:     -1,
			wantDiscard:      true,
		},
		{
			name:             "refused EXEC (NOPERM) dedicated pipeline pool",
			execReply:        "-NOPERM exec refused\r\n",
			wantErr:          "NOPERM exec refused",
			pipelinePoolSize: 1,
			maxRedirects:     -1,
			wantDiscard:      true,
			followUpPipeline: true,
		},
		{
			name:             "CLUSTERDOWN on EXEC retries on fresh conn",
			execReply:        "-CLUSTERDOWN cluster is down\r\n",
			pipelinePoolSize: -1,
			maxRedirects:     2,
			wantDiscard:      true,
			retrySucceeds:    true,
		},
		{
			name:             "EXECABORT keeps conn poolable",
			execReply:        "-EXECABORT transaction discarded\r\n",
			wantErr:          "EXECABORT transaction discarded",
			pipelinePoolSize: -1,
			maxRedirects:     -1,
			wantDiscard:      false,
		},
		{
			name:             "Nil EXEC keeps conn poolable",
			execReply:        "*-1\r\n",
			wantErr:          redis.Nil.Error(),
			pipelinePoolSize: -1,
			maxRedirects:     -1,
			wantDiscard:      false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			_, port, _ := net.SplitHostPort(ln.Addr().String())

			var mu sync.Mutex
			dataConns := 0
			execCount := 0
			nestedMulti := false

			go func() {
				for {
					conn, err := ln.Accept()
					if err != nil {
						return
					}
					go func() {
						defer conn.Close()
						rd := bufio.NewReader(conn)
						inMulti := false
						countedData := false
						for {
							args, err := readRESPCommand(rd)
							if err != nil {
								return
							}
							name := strings.ToLower(args[0])
							var reply string
							switch name {
							case "hello":
								reply = "-ERR unknown command 'hello'\r\n"
							case "cluster":
								reply = fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:%s\r\n", port)
							case "command":
								reply = "*0\r\n"
							case "multi":
								if !countedData {
									countedData = true
									mu.Lock()
									dataConns++
									mu.Unlock()
								}
								if inMulti {
									mu.Lock()
									nestedMulti = true
									mu.Unlock()
									reply = "-ERR MULTI calls can not be nested\r\n"
								} else {
									inMulti = true
									reply = "+OK\r\n"
								}
							case "exec":
								mu.Lock()
								execCount++
								attempt := execCount
								mu.Unlock()
								if tc.retrySucceeds && attempt > 1 {
									inMulti = false
									reply = "*1\r\n+OK\r\n"
								} else {
									reply = tc.execReply
									if reply == "*-1\r\n" || strings.HasPrefix(reply, "-EXECABORT") {
										inMulti = false
									}
								}
							case "get":
								if !countedData {
									countedData = true
									mu.Lock()
									dataConns++
									mu.Unlock()
								}
								if inMulti {
									reply = "+QUEUED\r\n"
								} else {
									reply = "$4\r\nreal\r\n"
								}
							default:
								if inMulti {
									reply = "+QUEUED\r\n"
								} else {
									reply = "+OK\r\n"
								}
							}
							if _, err := io.WriteString(conn, reply); err != nil {
								return
							}
						}
					}()
				}
			}()

			cluster := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs:                    []string{ln.Addr().String()},
				Protocol:                 2,
				DisableIdentity:          true,
				MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				PoolSize:                 1,
				PipelinePoolSize:         tc.pipelinePoolSize,
				ReadTimeout:              time.Second,
				MaxRedirects:             tc.maxRedirects,
				MinRetryBackoff:          time.Millisecond,
				MaxRetryBackoff:          time.Millisecond,
			})
			defer cluster.Close()

			ctx := context.Background()
			_, err = cluster.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Set(ctx, "k", "v", 0)
				return nil
			})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("TxPipelined err = %v, want nil", err)
				}
			} else if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("TxPipelined err = %v, want %q", err, tc.wantErr)
			}

			var got string
			if tc.followUpPipeline {
				var getCmd *redis.StringCmd
				_, err = cluster.Pipelined(ctx, func(pipe redis.Pipeliner) error {
					getCmd = pipe.Get(ctx, "k")
					return nil
				})
				if err != nil {
					t.Fatalf("follow-up Pipelined err = %v", err)
				}
				got = getCmd.Val()
			} else {
				got, err = cluster.Get(ctx, "k").Result()
				if err != nil {
					t.Fatalf("follow-up Get err = %v", err)
				}
			}
			if got != "real" {
				t.Fatalf("follow-up GET = %q, want \"real\"; uncleared MULTI leaked onto pooled conn", got)
			}

			mu.Lock()
			gotConns := dataConns
			gotNested := nestedMulti
			mu.Unlock()
			if gotNested {
				t.Fatalf("retry reused dirty MULTI connection and sent nested MULTI")
			}
			wantConns := 1
			if tc.wantDiscard {
				wantConns = 2
			}
			if gotConns != wantConns {
				t.Fatalf("data connections dialed = %d, want %d (wantDiscard=%v)", gotConns, wantConns, tc.wantDiscard)
			}
		})
	}
}
