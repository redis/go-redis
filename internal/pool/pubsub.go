package pool

import (
	"context"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"weak"
)

// PubSubStats contains pub/sub connection pool stats.
//
// TODO(cxl): the uint32 fields below will be changed to atomic.Uint32 in v10,
// which is a breaking API change.
type PubSubStats struct {
	Created   uint32
	Untracked uint32
	Active    uint32
}

// PubSubPool manages a pool of PubSub connections.
type PubSubPool struct {
	opt       *Options
	netDialer func(ctx context.Context, network, addr string) (net.Conn, error)

	// Map to track active PubSub connections
	activeConns sync.Map // map[uint64]*Conn (connID -> conn)
	// dialing holds connections between NewConn and TrackConn that their owner
	// marked with MarkDialing, so Filter can close them mid-handshake.
	dialing sync.Map // map[uint64]*Conn (connID -> conn)
	// trackMu orders TrackConn's closed check with Close, so a connection
	// tracked during Close is either closed by Close or rejected.
	trackMu  sync.Mutex
	closeCtx context.Context
	cancel   context.CancelFunc
	stats    PubSubStats
}

// NewPubSubPool implements a pool for PubSub connections.
// It intentionally does not implement the Pooler interface
func NewPubSubPool(opt *Options, netDialer func(ctx context.Context, network, addr string) (net.Conn, error)) *PubSubPool {
	p := &PubSubPool{
		opt:       opt,
		netDialer: netDialer,
	}
	p.closeCtx, p.cancel = context.WithCancel(context.Background())
	if opt.Metrics == nil {
		// Only pools on the global table are listed by GlobalPools.
		wp := weak.Make(p)
		livePoolsMu.Lock()
		livePubSubPools[wp] = struct{}{}
		livePoolsMu.Unlock()
		// Drops the entry for a pool that is collected without Close.
		runtime.AddCleanup(p, func(wp weak.Pointer[PubSubPool]) {
			livePoolsMu.Lock()
			delete(livePubSubPools, wp)
			livePoolsMu.Unlock()
		}, wp)
	}
	return p
}

// InitContext lets Close interrupt a dial or initialization callback even
// before there is a socket to close. The caller must release it after init.
func (p *PubSubPool) InitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.closeCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (p *PubSubPool) NewConn(ctx context.Context, network string, addr string, channels []string) (*Conn, error) {
	if p.Closed() {
		return nil, ErrClosed
	}

	cn, err := p.opt.dial(ctx, func(ctx context.Context) (net.Conn, error) {
		return p.netDialer(ctx, network, addr)
	})
	if err != nil {
		return nil, err
	}
	cn.pubsub = true
	// Set pool name for metrics
	cn.SetPoolName(p.opt.Name)
	cn.metrics = p.opt.Metrics
	atomic.AddUint32(&p.stats.Created, 1)
	return cn, nil
}

// TrackConn registers an initialized connection. If Close has already started,
// it closes the connection (including its initialization cleanup) and rejects it.
func (p *PubSubPool) TrackConn(cn *Conn) error {
	p.trackMu.Lock()
	if p.Closed() {
		// Conn.Close may run an onClose callback that reenters this pool.
		p.trackMu.Unlock()
		_ = cn.Close()
		return ErrClosed
	}

	atomic.AddUint32(&p.stats.Active, 1)
	p.activeConns.Store(cn.GetID(), cn)
	p.trackMu.Unlock()
	return nil
}

func (p *PubSubPool) UntrackConn(cn *Conn) {
	// LoadAndDelete ensures each connection is only decremented once,
	// guarding against double-decrement if Close() already untracked it.
	if _, loaded := p.activeConns.LoadAndDelete(cn.GetID()); !loaded {
		return
	}
	atomic.AddUint32(&p.stats.Active, ^uint32(0))
	atomic.AddUint32(&p.stats.Untracked, 1)
}

func (p *PubSubPool) Close() error {
	// Finish any in-flight TrackConn and reject later ones before the walk.
	// Filter also interrupts pending handshakes, outside trackMu so cleanup
	// callbacks can reenter the pool.
	p.trackMu.Lock()
	p.cancel()
	p.trackMu.Unlock()
	livePoolsMu.Lock()
	delete(livePubSubPools, weak.Make(p))
	livePoolsMu.Unlock()
	p.Filter(func(*Conn) bool { return true })
	return nil
}

// Name returns the pool's configured name, the one its connections carry (Conn.PoolName).
func (p *PubSubPool) Name() string { return p.opt.Name }

func (p *PubSubPool) Stats() *PubSubStats {
	// load stats atomically
	return &PubSubStats{
		Created:   atomic.LoadUint32(&p.stats.Created),
		Untracked: atomic.LoadUint32(&p.stats.Untracked),
		Active:    atomic.LoadUint32(&p.stats.Active),
	}
}

// MarkDialing lets Filter see cn before it is tracked: a connection still in
// its handshake has no read for a broken peer to fail, and with no read
// timeout it could wait on that peer forever. After the mark it runs check,
// so a check that tests for a walk the connection may have missed runs only
// once a later walk can no longer miss it
// (TestPubSubPoolMarkDialingChecksAfterMark). If check fails, MarkDialing
// unmarks cn and returns the error. The owner hands cn over with TrackDialing,
// or discards it with UnmarkDialing, and keeps the stats and the final Close.
func (p *PubSubPool) MarkDialing(cn *Conn, check func() error) error {
	p.dialing.Store(cn.GetID(), cn)
	// The dial may have returned after Close walked the pool. Publish
	// first so either that walk sees cn or we observe the closed pool.
	if p.Closed() {
		p.UnmarkDialing(cn)
		return ErrClosed
	}
	if check == nil {
		return nil
	}
	if err := check(); err != nil {
		p.UnmarkDialing(cn)
		return err
	}
	return nil
}

// TrackDialing tracks a connection marked with MarkDialing, then unmarks it.
// In that order cn is always in one of the sets Filter walks
// (TestPubSubPoolFilterRacesTrack). It unmarks cn even if TrackConn fails.
func (p *PubSubPool) TrackDialing(cn *Conn) error {
	err := p.TrackConn(cn)
	p.UnmarkDialing(cn)
	return err
}

// Closed reports whether Close has started.
func (p *PubSubPool) Closed() bool { return p.closeCtx.Err() != nil }

// UnmarkDialing removes a connection MarkDialing added.
func (p *PubSubPool) UnmarkDialing(cn *Conn) {
	p.dialing.Delete(cn.GetID())
}

// Filter untracks and closes the tracked connections fn selects. It
// claims each entry with LoadAndDelete, so a concurrent UntrackConn or Close
// neither double-counts it nor closes it twice. The PubSub that owns a closed
// connection sees its read fail and reconnects, as after any broken connection;
// its own UntrackConn is then a no-op.
//
// Filter also closes the connections marked with MarkDialing that fn selects,
// so their handshake fails; their owner discards them. It walks those first:
// TrackDialing tracks a connection before it unmarks it, so one that leaves
// the dialing set during the walk is already tracked.
func (p *PubSubPool) Filter(fn func(*Conn) bool) {
	var conns []*Conn
	p.dialing.Range(func(_, value interface{}) bool {
		if cn := value.(*Conn); fn(cn) {
			conns = append(conns, cn)
		}
		return true
	})
	p.activeConns.Range(func(key, value interface{}) bool {
		cn := value.(*Conn)
		if !fn(cn) {
			return true
		}
		if _, loaded := p.activeConns.LoadAndDelete(key); !loaded {
			return true
		}
		atomic.AddUint32(&p.stats.Active, ^uint32(0))
		atomic.AddUint32(&p.stats.Untracked, 1)
		conns = append(conns, cn)
		return true
	})

	// cn.Close runs the connection's onClose callback, which may reenter the pool.
	for _, cn := range conns {
		_ = cn.Close()
	}
}
