package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPubSubPoolTrackConnClose(t *testing.T) {
	for _, order := range []string{"track-before-close", "close-before-track", "concurrent"} {
		t.Run(order, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
				return client, nil
			})
			cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
			if err != nil {
				t.Fatal(err)
			}
			var cleanupCalls atomic.Int32
			cn.SetOnClose(func() error {
				cleanupCalls.Add(1)
				// Cleanup callbacks must be able to reenter the pool.
				return p.Close()
			})
			var trackErr error
			switch order {
			case "track-before-close":
				trackErr = p.TrackConn(cn)
				if trackErr != nil {
					t.Fatal(trackErr)
				}
				if got := p.Stats().Active; got != 1 {
					t.Fatalf("active connections = %d, want 1", got)
				}
				_ = p.Close()
			case "close-before-track":
				_ = p.Close()
				trackErr = p.TrackConn(cn)
				if !errors.Is(trackErr, ErrClosed) {
					t.Fatalf("TrackConn error = %v, want ErrClosed", trackErr)
				}
			case "concurrent":
				var wg sync.WaitGroup
				start := make(chan struct{})
				wg.Add(2)
				go func() {
					defer wg.Done()
					<-start
					trackErr = p.TrackConn(cn)
				}()
				go func() {
					defer wg.Done()
					<-start
					_ = p.Close()
				}()
				close(start)
				wg.Wait()
			}
			if trackErr != nil && !errors.Is(trackErr, ErrClosed) {
				t.Fatal(trackErr)
			}
			wantUntracked := uint32(1)
			if order == "close-before-track" {
				wantUntracked = 0
			} else if order == "concurrent" && trackErr != nil {
				// Rejection under trackMu never registers the connection.
				wantUntracked = 0
			}
			if got := p.Stats(); *got != (PubSubStats{Created: 1, Untracked: wantUntracked}) {
				t.Errorf("stats = %+v, want Created=1 Active=0 Untracked=%d", got, wantUntracked)
			}
			if got := cleanupCalls.Load(); got != 1 {
				t.Errorf("cleanup calls = %d, want 1", got)
			}
			_ = server.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := server.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
				t.Errorf("peer read error = %v, want EOF", err)
			}
			// Assert resource cleanup above before manually closing anything.
			// Repeated cleanup must not double-count a tracked connection or
			// underflow Active for a rejected connection.
			p.UntrackConn(cn)
			_ = p.Close()
			_ = cn.Close()
			if got := p.Stats(); *got != (PubSubStats{Created: 1, Untracked: wantUntracked}) {
				t.Errorf("stats after repeated cleanup = %+v, want Created=1 Active=0 Untracked=%d", got, wantUntracked)
			}
			if got := cleanupCalls.Load(); got != 1 {
				t.Errorf("cleanup calls after repeated cleanup = %d, want 1", got)
			}
			if _, err := p.NewConn(context.Background(), "tcp", "unused", nil); !errors.Is(err, ErrClosed) {
				t.Errorf("NewConn after Close = %v, want ErrClosed", err)
			}
		})
	}
}

func TestPubSubPoolFilter(t *testing.T) {
	for _, order := range []string{"sequential", "concurrent"} {
		t.Run(order, func(t *testing.T) {
			var peers []net.Conn
			p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
				client, server := net.Pipe()
				peers = append(peers, server)
				return client, nil
			})
			var cleanupCalls [2]atomic.Int32
			conns := make([]*Conn, 2)
			for i := range conns {
				cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
				if err != nil {
					t.Fatal(err)
				}
				cn.SetOnClose(func() error {
					cleanupCalls[i].Add(1)
					return nil
				})
				if err := p.TrackConn(cn); err != nil {
					t.Fatal(err)
				}
				conns[i] = cn
			}
			defer func() {
				for _, peer := range peers {
					_ = peer.Close()
				}
			}()
			dropped, kept := conns[0], conns[1]
			filter := func(cn *Conn) bool { return cn == dropped }

			switch order {
			case "sequential":
				p.Filter(filter)
				if got := p.Stats(); *got != (PubSubStats{Created: 2, Active: 1, Untracked: 1}) {
					t.Fatalf("stats after Filter = %+v, want Created=2 Active=1 Untracked=1", got)
				}
				if !dropped.IsClosed() || kept.IsClosed() {
					t.Fatalf("closed: dropped=%v kept=%v, want true false", dropped.IsClosed(), kept.IsClosed())
				}
				_ = peers[0].SetReadDeadline(time.Now().Add(time.Second))
				if _, err := peers[0].Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
					t.Errorf("dropped peer read error = %v, want EOF", err)
				}
				// The owning PubSub untracks and closes the connection when it
				// notices the failed read; that must not count it again.
				p.UntrackConn(dropped)
				_ = dropped.Close()
				_ = p.Close()
			case "concurrent":
				// Filter races the owner releasing the connection and Close.
				var wg sync.WaitGroup
				start := make(chan struct{})
				wg.Add(3)
				go func() {
					defer wg.Done()
					<-start
					p.Filter(filter)
				}()
				go func() {
					defer wg.Done()
					<-start
					p.UntrackConn(dropped)
					_ = dropped.Close()
				}()
				go func() {
					defer wg.Done()
					<-start
					_ = p.Close()
				}()
				close(start)
				wg.Wait()
			}

			if got := p.Stats(); *got != (PubSubStats{Created: 2, Untracked: 2}) {
				t.Errorf("final stats = %+v, want Created=2 Active=0 Untracked=2", got)
			}
			for i := range cleanupCalls {
				if got := cleanupCalls[i].Load(); got != 1 {
					t.Errorf("conn %d cleanup calls = %d, want 1", i, got)
				}
			}
		})
	}
}

func TestPubSubPoolFilterClosesDialingConns(t *testing.T) {
	var peers []net.Conn
	p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		peers = append(peers, server)
		return client, nil
	})
	defer func() {
		_ = p.Close()
		for _, peer := range peers {
			_ = peer.Close()
		}
	}()
	conns := make([]*Conn, 3)
	for i := range conns {
		cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = cn
	}
	selected, unselected, unmarked := conns[0], conns[1], conns[2]
	for _, cn := range conns {
		if err := p.MarkDialing(cn, nil); err != nil {
			t.Fatal(err)
		}
	}
	p.UnmarkDialing(unmarked)

	p.Filter(func(cn *Conn) bool { return cn != unselected })

	if !selected.IsClosed() || unselected.IsClosed() || unmarked.IsClosed() {
		t.Fatalf("closed: selected=%v unselected=%v unmarked=%v, want true false false",
			selected.IsClosed(), unselected.IsClosed(), unmarked.IsClosed())
	}
	// A dialing connection is not tracked yet: its owner keeps the stats.
	if got := p.Stats(); *got != (PubSubStats{Created: 3}) {
		t.Fatalf("stats after Filter = %+v, want Created=3", got)
	}
}

// TestPubSubPoolFilterRacesTrack checks that Filter closes every connection
// that was marked as dialing when it started, even one its owner tracks and
// unmarks while the walk runs.
func TestPubSubPoolFilterRacesTrack(t *testing.T) {
	for range 300 {
		var peersMu sync.Mutex
		var peers []net.Conn
		p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			peersMu.Lock()
			peers = append(peers, server)
			peersMu.Unlock()
			return client, nil
		})
		conns := make([]*Conn, 8)
		for i := range conns {
			cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.MarkDialing(cn, nil); err != nil {
				t.Fatal(err)
			}
			conns[i] = cn
		}

		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, cn := range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if err := p.TrackDialing(cn); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p.Filter(func(*Conn) bool { return true })
		}()
		close(start)
		wg.Wait()

		for i, cn := range conns {
			if !cn.IsClosed() {
				t.Fatalf("conn %d was dialing when Filter started but is still open", i)
			}
		}
		_ = p.Close()
		for _, peer := range peers {
			_ = peer.Close()
		}
	}
}

// TestPubSubPoolMarkDialingChecksAfterMark checks that MarkDialing runs its
// check only once a walk can see the connection, and unmarks it when the
// check fails.
func TestPubSubPoolMarkDialingChecksAfterMark(t *testing.T) {
	var peers []net.Conn
	p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		peers = append(peers, server)
		return client, nil
	})
	defer func() {
		_ = p.Close()
		for _, peer := range peers {
			_ = peer.Close()
		}
	}()
	newConn := func() *Conn {
		cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
		if err != nil {
			t.Fatal(err)
		}
		return cn
	}

	// A walk from inside the check, standing in for a switch whose walk ran
	// just before the check, must see the connection.
	cn := newConn()
	if err := p.MarkDialing(cn, func() error {
		p.Filter(func(*Conn) bool { return true })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !cn.IsClosed() {
		t.Fatal("a walk during the check did not see the marked connection")
	}

	// A failed check unmarks the connection.
	errCheck := errors.New("check failed")
	cn = newConn()
	if err := p.MarkDialing(cn, func() error { return errCheck }); !errors.Is(err, errCheck) {
		t.Fatalf("MarkDialing error = %v, want %v", err, errCheck)
	}
	p.Filter(func(*Conn) bool { return true })
	if cn.IsClosed() {
		t.Fatal("a connection whose check failed stayed marked")
	}
}

func TestPubSubPoolCloseDuringMarkDialing(t *testing.T) {
	for _, order := range []string{"before mark", "during check"} {
		t.Run(order, func(t *testing.T) {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			p := NewPubSubPool(&Options{}, func(context.Context, string, string) (net.Conn, error) {
				return local, nil
			})
			cn, err := p.NewConn(context.Background(), "tcp", "unused", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer cn.Close()
			var calls atomic.Int32
			cn.SetOnClose(func() error {
				calls.Add(1)
				return p.Close() // teardown must run outside trackMu
			})
			if order == "before mark" {
				_ = p.Close()
				if err := p.MarkDialing(cn, nil); err != ErrClosed {
					t.Fatalf("MarkDialing after Close returned %v, want ErrClosed", err)
				}
				if _, ok := p.dialing.Load(cn.GetID()); ok {
					t.Error("rejected connection stayed marked")
				}
				_ = cn.Close() // still the caller's responsibility on rejection
			} else {
				_ = p.MarkDialing(cn, func() error { return p.Close() })
				p.UnmarkDialing(cn)
			}
			if !cn.IsClosed() || calls.Load() != 1 {
				t.Fatalf("closed = %v, cleanup calls = %d, want true, 1", cn.IsClosed(), calls.Load())
			}
			if got := *p.Stats(); got != (PubSubStats{Created: 1}) {
				t.Errorf("stats = %+v, want only Created=1", got)
			}
		})
	}
}
