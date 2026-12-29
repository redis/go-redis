package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

const testPipelineErrMsg = "ERR value is not an integer or out of range"

type recordedPipelineDuration struct {
	operationName string
	cmdCount      int
	err           error
}

type recordedClientError struct {
	errorType  string
	statusCode string
	isInternal bool
}

type pipelineMetricRecorder struct {
	mu        sync.Mutex
	durations []recordedPipelineDuration
	errors    []recordedClientError
}

func (r *pipelineMetricRecorder) RecordOperationDuration(context.Context, time.Duration, Cmder, int, error, ConnInfo, int) {
}

func (r *pipelineMetricRecorder) RecordPipelineOperationDuration(_ context.Context, _ time.Duration, operationName string, cmdCount int, _ int, err error, _ ConnInfo, _ int) {
	r.mu.Lock()
	r.durations = append(r.durations, recordedPipelineDuration{
		operationName: operationName,
		cmdCount:      cmdCount,
		err:           err,
	})
	r.mu.Unlock()
}

func (r *pipelineMetricRecorder) RecordConnectionCreateTime(context.Context, time.Duration, ConnInfo) {
}

func (r *pipelineMetricRecorder) RecordConnectionRelaxedTimeout(context.Context, int, ConnInfo, string, string) {
}

func (r *pipelineMetricRecorder) RecordConnectionHandoff(context.Context, ConnInfo, string) {}

func (r *pipelineMetricRecorder) RecordError(_ context.Context, errorType string, _ ConnInfo, statusCode string, isInternal bool, _ int) {
	r.mu.Lock()
	r.errors = append(r.errors, recordedClientError{
		errorType:  errorType,
		statusCode: statusCode,
		isInternal: isInternal,
	})
	r.mu.Unlock()
}

func (r *pipelineMetricRecorder) RecordMaintenanceNotification(context.Context, ConnInfo, string) {}
func (r *pipelineMetricRecorder) RecordConnectionWaitTime(context.Context, time.Duration, ConnInfo) {
}
func (r *pipelineMetricRecorder) RecordConnectionClosed(context.Context, ConnInfo, string, error) {}
func (r *pipelineMetricRecorder) RecordPubSubMessage(context.Context, ConnInfo, string, string, bool) {
}

func (r *pipelineMetricRecorder) RecordStreamLag(context.Context, time.Duration, ConnInfo, string, string, string) {
}

func (r *pipelineMetricRecorder) reset() {
	r.mu.Lock()
	r.durations = nil
	r.errors = nil
	r.mu.Unlock()
}

func (r *pipelineMetricRecorder) snapshot() ([]recordedPipelineDuration, []recordedClientError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedPipelineDuration(nil), r.durations...), append([]recordedClientError(nil), r.errors...)
}

// newPipelineMetricTestServer starts a minimal RESP2 server that answers
// HELLO/CLIENT/PING/SET with +OK, GET with $-1, INCR with -ERR, and buffers
// MULTI..EXEC transactions.
func newPipelineMetricTestServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				servePipelineMetricConn(conn)
			}()
		}
	}()
	return ln.Addr().String()
}

func servePipelineMetricConn(conn net.Conn) {
	defer conn.Close()
	rd := bufio.NewReader(conn)
	var inTx bool
	var queued []string

	replyFor := func(name string) string {
		switch name {
		case "GET":
			return "$-1\r\n"
		case "INCR":
			return "-" + testPipelineErrMsg + "\r\n"
		case "PING":
			return "+PONG\r\n"
		case "HELLO":
			return "*4\r\n$6\r\nserver\r\n$5\r\nredis\r\n$5\r\nproto\r\n:2\r\n"
		default:
			return "+OK\r\n"
		}
	}

	for {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		args, err := readRESPCommand(rd)
		if err != nil || len(args) == 0 {
			return
		}
		name := strings.ToUpper(args[0])
		if name == "MULTI" {
			inTx = true
			queued = nil
			if _, err := conn.Write([]byte("+OK\r\n")); err != nil {
				return
			}
			continue
		}
		if name == "EXEC" {
			var b strings.Builder
			fmt.Fprintf(&b, "*%d\r\n", len(queued))
			for _, q := range queued {
				b.WriteString(replyFor(q))
			}
			inTx = false
			queued = nil
			if _, err := conn.Write([]byte(b.String())); err != nil {
				return
			}
			continue
		}
		if inTx {
			queued = append(queued, name)
			if _, err := conn.Write([]byte("+QUEUED\r\n")); err != nil {
				return
			}
			continue
		}
		if _, err := conn.Write([]byte(replyFor(name))); err != nil {
			return
		}
	}
}

type pipelineMetricCase struct {
	name          string
	enqueue       func(ctx context.Context, p Pipeliner)
	wantExecErr   error
	wantExecErrIs string
	wantMetricErr string
	wantMetricNil bool
	wantErrType   string
	wantErrCount  int
}

func assertPipelineMetricOutcome(
	t *testing.T,
	tc pipelineMetricCase,
	execErr error,
	wantOp string,
	wantCmdCount int,
	durations []recordedPipelineDuration,
	recErrs []recordedClientError,
) {
	t.Helper()
	if tc.wantExecErrIs != "" {
		if execErr == nil || !strings.Contains(execErr.Error(), tc.wantExecErrIs) {
			t.Fatalf("Exec err = %v, want substring %q", execErr, tc.wantExecErrIs)
		}
	} else if !errors.Is(execErr, tc.wantExecErr) {
		t.Fatalf("Exec err = %v, want %v", execErr, tc.wantExecErr)
	}

	if len(durations) != 1 {
		t.Fatalf("RecordPipelineOperationDuration called %d times, want 1 (%+v)", len(durations), durations)
	}
	gotDur := durations[0]
	if gotDur.operationName != wantOp {
		t.Errorf("operationName = %q, want %q", gotDur.operationName, wantOp)
	}
	if gotDur.cmdCount != wantCmdCount {
		t.Errorf("cmdCount = %d, want %d", gotDur.cmdCount, wantCmdCount)
	}
	switch {
	case tc.wantMetricErr != "":
		if gotDur.err == nil || !strings.Contains(gotDur.err.Error(), tc.wantMetricErr) {
			t.Errorf("duration err = %v, want substring %q", gotDur.err, tc.wantMetricErr)
		}
	case tc.wantMetricNil:
		if !errors.Is(gotDur.err, Nil) {
			t.Errorf("duration err = %v, want Nil", gotDur.err)
		}
	default:
		if gotDur.err != nil {
			t.Errorf("duration err = %v, want nil", gotDur.err)
		}
	}

	if len(recErrs) != tc.wantErrCount {
		t.Fatalf("RecordError called %d times (%+v), want %d", len(recErrs), recErrs, tc.wantErrCount)
	}
	if tc.wantErrCount == 1 {
		got := recErrs[0]
		if got.errorType != tc.wantErrType || got.statusCode != tc.wantErrType || got.isInternal {
			t.Errorf("RecordError = %+v, want errorType=%q statusCode=%q isInternal=false", got, tc.wantErrType, tc.wantErrType)
		}
	}
}

func standardPipelineMetricCases(checkOKThenNil bool) []pipelineMetricCase {
	cases := []pipelineMetricCase{
		{
			name: "ok_then_err",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Set(ctx, "{a}:k", "v", 0)
				p.Incr(ctx, "{a}:k")
			},
			wantExecErrIs: testPipelineErrMsg,
			wantMetricErr: testPipelineErrMsg,
			wantErrType:   "ERR",
			wantErrCount:  1,
		},
		{
			name: "nil_then_err",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Incr(ctx, "{a}:k")
			},
			wantExecErr:   Nil,
			wantMetricErr: testPipelineErrMsg,
			wantErrType:   "ERR",
			wantErrCount:  1,
		},
		{
			name: "nil_then_ok",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Ping(ctx)
			},
			wantExecErr:   Nil,
			wantMetricNil: true,
			wantErrType:   ErrorTypeNil,
			wantErrCount:  1,
		},
		{
			name: "ok_then_ok",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Set(ctx, "{a}:k", "v", 0)
				p.Ping(ctx)
			},
			wantExecErr:  nil,
			wantErrCount: 0,
		},
	}
	if checkOKThenNil {
		cases = append(cases, pipelineMetricCase{
			name: "ok_then_nil",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Ping(ctx)
				p.Get(ctx, "{a}:missing")
			},
			wantExecErr:   Nil,
			wantMetricNil: true,
			wantErrType:   ErrorTypeNil,
			wantErrCount:  1,
		})
	}
	return cases
}

func TestPipelineMetricErr_StandalonePipeline(t *testing.T) {
	addr := newPipelineMetricTestServer(t)
	rec := &pipelineMetricRecorder{}
	client := NewClient(&Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		OTelRecorder:    rec,
	})
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	for _, tc := range standardPipelineMetricCases(true) {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			pipe := client.Pipeline()
			tc.enqueue(ctx, pipe)
			_, execErr := pipe.Exec(ctx)
			durs, errs := rec.snapshot()
			assertPipelineMetricOutcome(t, tc, execErr, "PIPELINE", 2, durs, errs)
		})
	}
}

func TestPipelineMetricErr_StandaloneTxPipeline(t *testing.T) {
	addr := newPipelineMetricTestServer(t)
	rec := &pipelineMetricRecorder{}
	client := NewClient(&Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		OTelRecorder:    rec,
	})
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	for _, tc := range standardPipelineMetricCases(false) {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			pipe := client.TxPipeline()
			tc.enqueue(ctx, pipe)
			_, execErr := pipe.Exec(ctx)
			durs, errs := rec.snapshot()
			assertPipelineMetricOutcome(t, tc, execErr, "MULTI", 4, durs, errs)
		})
	}
}

func TestPipelineMetricErr_FDPipeline(t *testing.T) {
	addr := newPipelineMetricTestServer(t)
	rec := &pipelineMetricRecorder{}
	ap := fdPipelineTestAP(t, &Options{
		Addr:         addr,
		OTelRecorder: rec,
	})

	ctx := context.Background()
	for _, tc := range standardPipelineMetricCases(false) {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			pipe := ap.Pipeline()
			tc.enqueue(ctx, pipe)
			_, execErr := pipe.Exec(ctx)
			durs, errs := rec.snapshot()
			assertPipelineMetricOutcome(t, tc, execErr, "PIPELINE", 2, durs, errs)
		})
	}
}

func TestPipelineMetricErr_ClusterPipelineAndTx(t *testing.T) {
	addr := newPipelineMetricTestServer(t)
	rec := &pipelineMetricRecorder{}
	cluster := NewClusterClient(&ClusterOptions{
		Addrs:           []string{addr},
		Protocol:        2,
		DisableIdentity: true,
		OTelRecorder:    rec,
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{
				Start: 0,
				End:   16383,
				Nodes: []ClusterNode{{Addr: addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	cases := []struct {
		name          string
		tx            bool
		wantOp        string
		enqueue       func(ctx context.Context, p Pipeliner)
		wantExecErr   error
		wantMetricErr string
		wantMetricNil bool
	}{
		{
			name:   "pipeline_nil_then_err",
			wantOp: "PIPELINE",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Incr(ctx, "{a}:k")
			},
			wantExecErr:   Nil,
			wantMetricErr: testPipelineErrMsg,
		},
		{
			name:   "pipeline_nil_then_ok",
			wantOp: "PIPELINE",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Set(ctx, "{a}:k", "v", 0)
			},
			wantExecErr:   Nil,
			wantMetricNil: true,
		},
		{
			name:   "tx_nil_then_err",
			tx:     true,
			wantOp: "MULTI",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Incr(ctx, "{a}:k")
			},
			wantExecErr:   Nil,
			wantMetricErr: testPipelineErrMsg,
		},
		{
			name:   "tx_nil_then_ok",
			tx:     true,
			wantOp: "MULTI",
			enqueue: func(ctx context.Context, p Pipeliner) {
				p.Get(ctx, "{a}:missing")
				p.Set(ctx, "{a}:k", "v", 0)
			},
			wantExecErr:   Nil,
			wantMetricNil: true,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			var pipe Pipeliner
			if tc.tx {
				pipe = cluster.TxPipeline()
			} else {
				pipe = cluster.Pipeline()
			}
			tc.enqueue(ctx, pipe)
			_, execErr := pipe.Exec(ctx)
			if !errors.Is(execErr, tc.wantExecErr) {
				t.Fatalf("Exec err = %v, want %v", execErr, tc.wantExecErr)
			}
			durs, _ := rec.snapshot()
			var clusterDur *recordedPipelineDuration
			for i := range durs {
				if durs[i].operationName == tc.wantOp && durs[i].cmdCount == 2 {
					d := durs[i]
					clusterDur = &d
				}
			}
			if clusterDur == nil {
				t.Fatalf("no %s duration with cmdCount=2 recorded: %+v", tc.wantOp, durs)
			}
			if tc.wantMetricErr != "" {
				if clusterDur.err == nil || !strings.Contains(clusterDur.err.Error(), tc.wantMetricErr) {
					t.Fatalf("duration err = %v, want substring %q", clusterDur.err, tc.wantMetricErr)
				}
			} else if tc.wantMetricNil {
				if !errors.Is(clusterDur.err, Nil) {
					t.Fatalf("duration err = %v, want Nil", clusterDur.err)
				}
			}
		})
	}
}
