package pool

import (
	"context"
	"sync"
)

type wantConn struct {
	mu        sync.RWMutex    // protects ctx, done and sending of the result
	ctx       context.Context // context for dial, cleared after delivered or canceled
	cancelCtx context.CancelFunc
	done      bool                // true after delivered or canceled
	result    chan wantConnResult // channel to deliver connection or error
}

// getCtxForDial returns context for dial or nil if connection was delivered or canceled.
func (w *wantConn) getCtxForDial() context.Context {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.ctx
}

func (w *wantConn) tryDeliver(cn *Conn, err error) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return false
	}

	w.done = true
	w.ctx = nil

	w.result <- wantConnResult{cn: cn, err: err}
	close(w.result)

	return true
}

func (w *wantConn) cancel() *Conn {
	w.mu.Lock()
	var cn *Conn
	if w.done {
		select {
		case result := <-w.result:
			cn = result.cn
		default:
		}
	} else {
		close(w.result)
	}

	w.done = true
	w.ctx = nil
	w.mu.Unlock()

	return cn
}

func (w *wantConn) isOngoing() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return !w.done
}

type wantConnResult struct {
	cn  *Conn
	err error
}

const (
	wantConnQueueMinCap       = 8
	wantConnQueueMinShrinkCap = 1024
)

type wantConnQueue struct {
	mu    sync.Mutex
	items []*wantConn
	head  int
	count int
}

func newWantConnQueue() *wantConnQueue {
	return &wantConnQueue{
		items: make([]*wantConn, 0),
	}
}

func (q *wantConnQueue) enqueue(w *wantConn) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.count == len(q.items) {
		q.grow()
	}
	mask := len(q.items) - 1
	q.items[(q.head+q.count)&mask] = w
	q.count++
}

func (q *wantConnQueue) dequeue() (*wantConn, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.count == 0 {
		return nil, false
	}

	item := q.items[q.head]
	q.items[q.head] = nil
	q.count--
	if q.count == 0 {
		q.head = 0
	} else {
		q.head = (q.head + 1) & (len(q.items) - 1)
	}
	q.maybeShrink()
	return item, true
}

func (q *wantConnQueue) discardDoneAtFront() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	count := 0
	mask := len(q.items) - 1
	for q.count > 0 {
		if q.items[q.head].isOngoing() {
			break
		}
		q.items[q.head] = nil
		q.count--
		q.head = (q.head + 1) & mask
		count++
	}
	if q.count == 0 {
		q.head = 0
	}
	if count > 0 {
		q.maybeShrink()
	}
	return count
}

func (q *wantConnQueue) maybeShrink() {
	if len(q.items) > wantConnQueueMinShrinkCap && q.count <= len(q.items)>>2 {
		q.shrink()
	}
}

func (q *wantConnQueue) grow() {
	newCap := len(q.items) * 2
	if newCap < wantConnQueueMinCap {
		newCap = wantConnQueueMinCap
	}
	buf := make([]*wantConn, newCap)
	if q.count > 0 {
		n := copy(buf, q.items[q.head:])
		if n < q.count {
			copy(buf[n:], q.items[:q.count-n])
		}
	}
	q.items = buf
	q.head = 0
}

func (q *wantConnQueue) shrink() {
	newCap := len(q.items) >> 1
	for newCap > wantConnQueueMinShrinkCap && q.count <= newCap>>2 {
		newCap >>= 1
	}
	buf := make([]*wantConn, newCap)
	if q.count > 0 {
		tail := q.head + q.count
		if tail <= len(q.items) {
			copy(buf, q.items[q.head:tail])
		} else {
			n := copy(buf, q.items[q.head:])
			copy(buf[n:], q.items[:tail-len(q.items)])
		}
	}
	q.items = buf
	q.head = 0
}
