package redis

import (
	"context"
	"net"
	"testing"

	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
)

// This transport only accepts writes in memory. There is no server or read loop.
type pubSubMetricConn struct {
	net.Conn
	onWrite func()
}

func (cn *pubSubMetricConn) Write(p []byte) (int, error) {
	if cn.onWrite != nil {
		cn.onWrite()
	}
	return len(p), nil
}

func (*pubSubMetricConn) Close() error { return nil }

type pubSubReAuthMetricRecord struct {
	cn   *pool.Conn
	kind string
	code string
}

type pubSubReAuthMetricRecorder struct {
	otel.Recorder
	outcomes []pubSubReAuthMetricRecord
}

func (r *pubSubReAuthMetricRecorder) RecordReAuth(_ context.Context, cn *pool.Conn, kind, outcome string) {
	r.outcomes = append(r.outcomes, pubSubReAuthMetricRecord{cn, kind, outcome})
}

func newPubSubReAuthMetricFixture(t *testing.T) (*PubSub, *pool.PubSubPool, *pubSubMetricConn, *pubSubReAuthMetricRecorder) {
	t.Helper()
	first := new(pubSubMetricConn)
	transport := first
	p := pool.NewPubSubPool(&pool.Options{}, func(context.Context, string, string) (net.Conn, error) {
		cn := transport
		transport = new(pubSubMetricConn)
		return cn, nil
	})
	r := new(pubSubReAuthMetricRecorder)
	ps := &PubSub{
		opt: &Options{Addr: "stub:6379", Protocol: 3, WriteTimeout: -1},
		rec: r,
		newConn: func(ctx context.Context, addr string, channels []string, onInit ...func(*pool.Conn)) (*pool.Conn, error) {
			cn, err := p.NewConn(ctx, "tcp", addr, channels)
			if err != nil {
				return nil, err
			}
			cn.SetResp3(true)
			for _, f := range onInit {
				f(cn)
			}
			if err := p.TrackConn(cn); err != nil {
				return nil, err
			}
			return cn, nil
		},
		closeConn: func(cn *pool.Conn) error {
			p.UntrackConn(cn)
			return cn.Close()
		},
	}
	ps.init()
	t.Cleanup(func() {
		_ = ps.Close()
		_ = p.Close()
	})
	if _, err := ps.connWithLock(context.Background()); err != nil {
		t.Fatalf("new connection: %v", err)
	}
	return ps, p, first, r
}

func sendPubSubReAuthForMetric(t *testing.T, cn *pool.Conn) {
	t.Helper()
	if fn := cn.GetPubSubReAuth(); fn == nil {
		t.Fatal("missing re-auth callback")
	} else if err := fn("user", "pass"); err != nil {
		t.Fatalf("re-auth: %v", err)
	}
}

func assertPubSubReAuthTransportErrors(t *testing.T, r *pubSubReAuthMetricRecorder, conns ...*pool.Conn) {
	t.Helper()
	if len(r.outcomes) != len(conns) {
		t.Fatalf("recorded %d outcomes, want %d", len(r.outcomes), len(conns))
	}
	for i, cn := range conns {
		want := pubSubReAuthMetricRecord{cn, ReAuthConnectionKindPubSub, ReAuthOutcomeTransportError}
		if got := r.outcomes[i]; got != want {
			t.Fatalf("outcome %d = %+v, want %+v", i, got, want)
		}
	}
}

func TestPubSubReAuthMetricPoolClose(t *testing.T) {
	ps, p, _, r := newPubSubReAuthMetricFixture(t)
	cn := ps.cn
	sendPubSubReAuthForMetric(t, cn)
	sendPubSubReAuthForMetric(t, cn)
	assertPubSubReAuthTransportErrors(t, r)

	// The owning client shuts down this pool without closing each PubSub
	// handle, and there need not be any receiver to notice.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	assertPubSubReAuthTransportErrors(t, r, cn, cn)
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	assertPubSubReAuthTransportErrors(t, r, cn, cn)
}

func TestPubSubReAuthMetricReleaseHandoff(t *testing.T) {
	ps, _, _, r := newPubSubReAuthMetricFixture(t)
	cn := ps.cn
	sendPubSubReAuthForMetric(t, cn)
	if err := cn.MarkForHandoff("", 1); err != nil {
		t.Fatal(err)
	}
	sendPubSubReAuthForMetric(t, cn)
	next := ps.cn
	if next == nil || next == cn || !cn.IsClosed() {
		t.Fatal("release did not replace handoff connection")
	}
	assertPubSubReAuthTransportErrors(t, r, cn, cn)

	sendPubSubReAuthForMetric(t, next)
	assertPubSubReAuthTransportErrors(t, r, cn, cn)
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	assertPubSubReAuthTransportErrors(t, r, cn, cn, next)
}

func TestPubSubReAuthMetricCloseDuringWrite(t *testing.T) {
	ps, p, transport, r := newPubSubReAuthMetricFixture(t)
	cn := ps.cn
	sendPubSubReAuthForMetric(t, cn)
	transport.onWrite = func() {
		// Simulate a successful write that finishes just after shutdown
		// has already claimed earlier outstanding replies.
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	sendPubSubReAuthForMetric(t, cn)
	assertPubSubReAuthTransportErrors(t, r, cn, cn)
}
