package pool

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
)

// TestMinIdleDialFailuresAfterClose covers issue #4599. A background dial that
// starts from checkMinIdleConns reserves a pool slot. If the pool is closed
// while the dial is in flight, Close() resets the counters, and the failed dial
// must not decrement them again.
func TestMinIdleDialFailuresAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{}, 2)
		release := make(chan struct{})

		p := NewConnPool(&Options{
			PoolSize:           8,
			MinIdleConns:       2,
			MaxConcurrentDials: 2,
			DialerRetries:      1,
			Dialer: func(context.Context) (net.Conn, error) {
				started <- struct{}{}
				<-release
				return nil, errors.New("dial failed")
			},
		})

		<-started
		<-started

		if err := p.Close(); err != nil {
			t.Fatal(err)
		}

		close(release)
		synctest.Wait()

		if got := p.IdleLen(); got != 0 {
			t.Errorf("IdleLen() = %d, want 0", got)
		}
		if got := p.poolSize.Load(); got != 0 {
			t.Errorf("poolSize = %d, want 0", got)
		}
		if got := p.idleConnsLen.Load(); got != 0 {
			t.Errorf("idleConnsLen = %d, want 0", got)
		}
		if got := p.Stats().IdleConns; got != 0 {
			t.Errorf("Stats().IdleConns = %d, want 0", got)
		}
		if got := p.Stats().TotalConns; got != 0 {
			t.Errorf("Stats().TotalConns = %d, want 0", got)
		}
	})
}
