package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
)

func TestMinIdleDialCompletionAfterClose(t *testing.T) {
	for _, tc := range []struct {
		name      string
		panicDial bool
	}{{"error", false}, {"panic", true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan struct{}, 2)
				unblock := make(chan struct{})
				p := NewConnPool(&Options{
					PoolSize: 2, MinIdleConns: 2, MaxConcurrentDials: 2, DialerRetries: 1,
					Dialer: func(context.Context) (net.Conn, error) {
						started <- struct{}{}
						<-unblock
						if tc.panicDial {
							panic("dial panic")
						}
						return nil, errors.New("dial failed")
					},
				})
				<-started
				<-started
				if err := p.Close(); err != nil {
					t.Fatal(err)
				}
				close(unblock)
				synctest.Wait()
				if got := p.poolSize.Load(); got != 0 {
					t.Errorf("poolSize after close and dial completion = %d, want 0", got)
				}
				if got := p.idleConnsLen.Load(); got != 0 {
					t.Errorf("idleConnsLen after close and dial completion = %d, want 0", got)
				}
				stats := p.Stats()
				if stats.IdleConns != 0 || stats.TotalConns != 0 {
					t.Errorf("stats after close: %+v", stats)
				}
			})
		})
	}
}

func TestMinIdleReservationRacesClose(t *testing.T) {
	for i := 0; i < 1000; i++ {
		p := NewConnPool(&Options{PoolSize: 1})
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if p.reserveMinIdle() {
				p.releaseMinIdle()
			}
		}()
		close(start)
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		if p.reserveMinIdle() {
			t.Fatal("closed pool accepted a MinIdleConn reservation")
		}
		p.releaseMinIdle()
		if size, idle := p.poolSize.Load(), p.idleConnsLen.Load(); size != 0 || idle != 0 {
			t.Fatalf("iteration %d: poolSize=%d idleConnsLen=%d after close", i, size, idle)
		}
	}
}
