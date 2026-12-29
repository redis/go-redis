package redis

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestRole_Args(t *testing.T) {
	var captured Cmder
	c := captureCmdable(&captured)

	c.Role(context.Background())
	if want := []any{"role"}; !reflect.DeepEqual(captured.Args(), want) {
		t.Errorf("args = %#v, want %#v", captured.Args(), want)
	}
}

func TestRoleCmd_readReply(t *testing.T) {
	// ROLE replies the same in RESP2 and RESP3. The first reply is the one of
	// Redis 8.10; the others follow the reply schema of the command.
	tests := []struct {
		name  string
		reply string
		want  *Role
	}{
		{
			name:  "master",
			reply: "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n",
			want:  &Role{Role: "master", Replicas: []RoleReplica{}},
		},
		{
			name: "master with replicas",
			reply: "*3\r\n$6\r\nmaster\r\n:3129659\r\n*2\r\n" +
				"*3\r\n$9\r\n127.0.0.1\r\n$4\r\n9001\r\n$7\r\n3129242\r\n" +
				"*3\r\n$9\r\n127.0.0.1\r\n$4\r\n9002\r\n$7\r\n3129543\r\n",
			want: &Role{
				Role:       "master",
				ReplOffset: 3129659,
				Replicas: []RoleReplica{
					{IP: "127.0.0.1", Port: 9001, Offset: 3129242},
					{IP: "127.0.0.1", Port: 9002, Offset: 3129543},
				},
			},
		},
		{
			name:  "replica",
			reply: "*5\r\n$5\r\nslave\r\n$9\r\n127.0.0.1\r\n:9000\r\n$9\r\nconnected\r\n:3167038\r\n",
			want: &Role{
				Role:       "slave",
				MasterHost: "127.0.0.1",
				MasterPort: 9000,
				State:      "connected",
				ReplOffset: 3167038,
			},
		},
		{
			name:  "sentinel",
			reply: "*2\r\n$8\r\nsentinel\r\n*2\r\n$13\r\nresque-master\r\n$12\r\nstats-master\r\n",
			want:  &Role{Role: "sentinel", Masters: []string{"resque-master", "stats-master"}},
		},
		{
			name:  "unknown role",
			reply: "*3\r\n$5\r\nproxy\r\n:1\r\n*1\r\n$1\r\na\r\n",
			want:  &Role{Role: "proxy"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewRoleCmd(context.Background(), "role")
			if err := cmd.readReply(proto.NewReader(strings.NewReader(tt.reply))); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(cmd.Val(), tt.want) {
				t.Errorf("val = %+v, want %+v", cmd.Val(), tt.want)
			}

			clone := cmd.Clone().(*RoleCmd)
			clone.Val().Role = "changed"
			for i := range clone.Val().Replicas {
				clone.Val().Replicas[i].Port = 0
			}
			for i := range clone.Val().Masters {
				clone.Val().Masters[i] = ""
			}
			if !reflect.DeepEqual(cmd.Val(), tt.want) {
				t.Errorf("val changed with its clone: %+v", cmd.Val())
			}
		})
	}

	t.Run("short reply", func(t *testing.T) {
		cmd := NewRoleCmd(context.Background(), "role")
		if err := cmd.readReply(proto.NewReader(strings.NewReader("*2\r\n$6\r\nmaster\r\n:0\r\n"))); err == nil {
			t.Errorf("reply accepted: %+v", cmd.Val())
		}
	})
}

func TestLatencyHistory_Args(t *testing.T) {
	var captured Cmder
	c := captureCmdable(&captured)

	c.LatencyHistory(context.Background(), "command")
	if want := []any{"latency", "history", "command"}; !reflect.DeepEqual(captured.Args(), want) {
		t.Errorf("args = %#v, want %#v", captured.Args(), want)
	}
}

func TestLatencyHistoryCmd_readReply(t *testing.T) {
	want := []LatencySample{
		{Time: time.Unix(1795191463, 0), Latency: 118 * time.Millisecond},
		{Time: time.Unix(1795191464, 0), Latency: 354 * time.Millisecond},
	}

	// The reply of Redis 8.10 to LATENCY HISTORY, the same in RESP2 and RESP3.
	const reply = "*2\r\n*2\r\n:1795191463\r\n:118\r\n*2\r\n:1795191464\r\n:354\r\n"

	cmd := NewLatencyHistoryCmd(context.Background(), "latency", "history", "command")
	if err := cmd.readReply(proto.NewReader(strings.NewReader(reply))); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cmd.Val(), want) {
		t.Errorf("val = %+v, want %+v", cmd.Val(), want)
	}

	clone := cmd.Clone().(*LatencyHistoryCmd)
	clone.Val()[0].Latency = 0
	if !reflect.DeepEqual(cmd.Val(), want) {
		t.Errorf("val changed with its clone: %+v", cmd.Val())
	}

	t.Run("unknown event", func(t *testing.T) {
		cmd := NewLatencyHistoryCmd(context.Background(), "latency", "history", "nope")
		if err := cmd.readReply(proto.NewReader(strings.NewReader("*0\r\n"))); err != nil {
			t.Fatal(err)
		}
		if len(cmd.Val()) != 0 {
			t.Errorf("val = %+v, want no samples", cmd.Val())
		}
	})

	t.Run("short sample", func(t *testing.T) {
		cmd := NewLatencyHistoryCmd(context.Background(), "latency", "history", "command")
		if err := cmd.readReply(proto.NewReader(strings.NewReader("*1\r\n*1\r\n:1\r\n"))); err == nil {
			t.Error("short sample accepted")
		}
	})
}

func TestDurationCmdRange(t *testing.T) {
	for _, tt := range []struct {
		precision time.Duration
		reply     string
		want      time.Duration
		overflow  bool
	}{
		{time.Second, "253402300799", 0, true},
		{time.Millisecond, "253402300799000", 0, true},
		{time.Second, "9223372036", 9223372036 * time.Second, false},
		{time.Millisecond, "9223372036854", 9223372036854 * time.Millisecond, false},
		{time.Second, "-1", -1, false},
		{time.Millisecond, "-2", -2, false},
	} {
		t.Run(tt.reply, func(t *testing.T) {
			cmd := NewDurationCmd(context.Background(), tt.precision)
			err := cmd.readReply(proto.NewReader(strings.NewReader(":" + tt.reply + "\r\n")))
			if tt.overflow {
				if !errors.Is(err, strconv.ErrRange) {
					t.Fatalf("got %v, %v; want range error", cmd.Val(), err)
				}
			} else if err != nil || cmd.Val() != tt.want {
				t.Fatalf("got %v, %v; want %v, nil", cmd.Val(), err, tt.want)
			}
		})
	}
}

func TestDurationOverflowKeepsNextPipelineReply(t *testing.T) {
	client := NewClient(&Options{Addr: "127.0.0.1:1", Protocol: 2})
	defer client.Close()
	ctx := context.Background()
	expiry := NewDurationCmd(ctx, time.Second, "expiretime", "distant")
	incr := NewIntCmd(ctx, "incr", "counter")
	rd := proto.NewReader(strings.NewReader(":253402300799\r\n:42\r\n"))
	err := client.baseClient.pipelineReadCmds(ctx, pushInjectionConn(t), rd, []Cmder{expiry, incr})
	if !errors.Is(err, strconv.ErrRange) || !errors.Is(expiry.Err(), strconv.ErrRange) {
		t.Fatalf("expected range error, got batch %v, expiry %v", err, expiry.Err())
	}
	if n, err := incr.Result(); err != nil || n != 42 {
		t.Fatalf("incr = %d, %v; want 42, nil", n, err)
	}
}
