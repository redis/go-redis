package redis

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// Ticket-leak check. Every write ticket created by the test binary is counted
// until it is released. After all tests ran the count must be zero; a ticket
// still live means some completion path did not settle its command. Tickets
// held for the D4 hold are given time to expire. The count does not depend on
// the cache staying reachable, so a leak on a collected cache is still seen.

const cscLeakWait = 10 * time.Second

// assertNoCSCTicketLeak fails t when c still holds write registrations after
// a short grace period.
func assertNoCSCTicketLeak(t testing.TB, c *LocalCache) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := c.barrier.pendingTotal()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("csc write barrier: %d registrations leaked", n)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMain(m *testing.M) {
	cscCountLiveTickets = true
	code := m.Run()
	// Checked even when tests failed, so a leak is never hidden by an
	// unrelated failure.
	deadline := time.Now().Add(cscLeakWait)
	for {
		n := cscLiveTickets.Load()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "FAIL: csc write barrier: %d write tickets never released\n", n)
			if code == 0 {
				code = 1
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	os.Exit(code)
}
