package redis

import (
	"context"
	"strings"
	"testing"
)

// The transaction cases queue SET, GET and INCR in that order.
func shortBufferServer(t *testing.T, tx bool) *cscPolicyServer {
	t.Helper()
	const bulk = "$5\r\nhello\r\n"
	return newCSCPolicyServer(t, func(args []string) string {
		name := strings.ToLower(args[0])
		if tx && (name == "set" || name == "get" || name == "incr") {
			return "+QUEUED\r\n"
		}
		switch name {
		case "hello":
			if len(args) > 1 && args[1] == "2" {
				return "*0\r\n"
			}
		case "exec":
			return "*3\r\n+OK\r\n" + bulk + ":1\r\n"
		case "get":
			return bulk
		case "incr":
			return ":1\r\n"
		}
		return ""
	})
}

func checkShortBuffer(t *testing.T, cmd *ZeroCopyStringCmd) {
	t.Helper()
	n, err := cmd.Result()
	if n != 0 || err == nil || err.Error() != "redis: buffer too small: need 5 bytes, have 2" || isRedisError(err) {
		t.Fatalf("GetToBuffer = (%d, %v), want a local buffer error", n, err)
	}
}

func TestGetToBufferShortPipeline(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		cluster bool
		tx      bool
	}{
		{"Pipeline", false, false},
		{"TxPipeline", false, true},
		{"ClusterPipeline", true, false},
		{"ClusterTxPipeline", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := shortBufferServer(t, tc.tx)
			var c UniversalClient
			if tc.cluster {
				c = NewClusterClient(&ClusterOptions{
					Addrs:           []string{s.addr},
					DisableIdentity: true,
					ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
						return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: s.addr}}}}, nil
					},
				})
			} else {
				c = NewClient(&Options{Addr: s.addr, DisableIdentity: true})
			}
			defer c.Close()
			var p Pipeliner
			if tc.tx {
				p = c.TxPipeline()
			} else {
				p = c.Pipeline()
			}
			before := p.Set(ctx, "{k}:item", "hello", 0)
			small := p.GetToBuffer(ctx, "{k}:item", make([]byte, 2))
			after := p.Incr(ctx, "{k}:count")
			_, err := p.Exec(ctx)
			checkShortBuffer(t, small)
			if err != small.Err() {
				t.Errorf("Exec = %v, want GetToBuffer error %v", err, small.Err())
			}
			if v, err := before.Result(); err != nil || v != "OK" {
				t.Errorf("SET = (%q, %v), want OK", v, err)
			}
			if v, err := after.Result(); err != nil || v != 1 || s.count("incr") != 1 {
				t.Errorf("INCR = (%d, %v), calls = %d, want one successful increment", v, err, s.count("incr"))
			}
		})
	}
}

func TestGetToBufferShortConn(t *testing.T) {
	ctx := context.Background()
	s := shortBufferServer(t, false)
	c := NewClient(&Options{Addr: s.addr, Protocol: 2, DisableIdentity: true})
	defer c.Close()
	conn := c.Conn()
	defer conn.Close()
	checkShortBuffer(t, conn.GetToBuffer(ctx, "k", make([]byte, 2)))
	// A first-command error reaches the pipeline retry decision directly.
	p := conn.Pipeline()
	small := p.GetToBuffer(ctx, "k", make([]byte, 2))
	fit := p.GetToBuffer(ctx, "k", make([]byte, 5))
	_, err := p.Exec(ctx)
	checkShortBuffer(t, small)
	if err != small.Err() || fit.Err() != nil || string(fit.Bytes()) != "hello" {
		t.Fatalf("Exec = %v, second GetToBuffer = (%q, %v)", err, fit.Bytes(), fit.Err())
	}
	if v, err := conn.Get(ctx, "k").Result(); err != nil || v != "hello" {
		t.Fatalf("GET after short buffer = (%q, %v), want hello", v, err)
	}
}

func TestGetToBufferShortAutoPipeline(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"HalfDuplex", "FullDuplex"} {
		t.Run(name, func(t *testing.T) {
			s := shortBufferServer(t, false)
			c := NewClient(&Options{Addr: s.addr, DisableIdentity: true, MaxRetries: -1})
			defer c.Close()
			fd := name == "FullDuplex"
			ap, err := c.AsyncAutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: fd, MaxConcurrentBatches: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer ap.Close()
			var small *ZeroCopyStringCmd
			var after *StringCmd
			if fd {
				if ap.fd == nil {
					t.Fatal("full-duplex engine not active")
				}
				small = ap.GetToBuffer(ctx, "k", make([]byte, 2))
				after = ap.Get(ctx, "k")
			} else {
				// Force a single batch split into two ordered retry runs.
				small = NewZeroCopyStringCmd(ctx, make([]byte, 2), "get", "k")
				after = NewStringCmd(ctx, "get", "k")
				ap.dispatchCmds(ctx, [][]Cmder{{small, after}}, 2)
			}
			checkShortBuffer(t, small)
			if v, err := after.Result(); err != nil || v != "hello" {
				t.Fatalf("GET after short buffer = (%q, %v), want hello", v, err)
			}
			if s.count("get") != 2 || s.count("hello") != 1 {
				t.Fatalf("want two GETs on one connection, got %v", s.snapshot())
			}
		})
	}
}

func TestGetToBufferShortFullDuplexFlush(t *testing.T) {
	ctx := context.Background()
	s := shortBufferServer(t, false)
	c := NewClient(&Options{Addr: s.addr, DisableIdentity: true})
	defer c.Close()
	// Closing the full-duplex engine flushes queued commands through
	// pooled pipelines, split at the change in retry policy.
	fd, _ := fdRerouteTestEngine(0, func(cmds []Cmder) error {
		return c.processPipeline(ctx, cmds)
	})
	small := NewZeroCopyStringCmd(ctx, make([]byte, 2), "get", "k")
	after := NewStringCmd(ctx, "get", "k")
	reqs := []fdReq{
		{cmd: small, batch: newAPBatch(), attempts: 1},
		{cmd: after, batch: newAPBatch(), attempts: 1},
	}
	if err := fd.flushReqs(ctx, reqs, 0); err != nil {
		t.Fatalf("flush aborted after GetToBuffer: %v", err)
	}
	checkShortBuffer(t, small)
	if v, err := after.Result(); err != nil || v != "hello" {
		t.Fatalf("GET after short buffer = (%q, %v), want hello", v, err)
	}
}
