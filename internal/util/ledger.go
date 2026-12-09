package util

import (
	"fmt"
	"sort"
	"sync"
)

type pubSubDeliveryEntry struct {
	channel, phase string
	subscribers    int64
	err            error
	completed      bool
	received       int
	wrong          []string
}

// PubSubDeliveryLedger is shared by the publisher and the subscription reader. Register the
// attempt before sending: the subscriber can see it before Publish returns.
type PubSubDeliveryLedger struct {
	mu      sync.Mutex
	entries map[string]*pubSubDeliveryEntry
	unknown []string
}

func (l *PubSubDeliveryLedger) Attempt(phase, channel string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = make(map[string]*pubSubDeliveryEntry)
	}
	id := fmt.Sprintf("%s/%d", channel, len(l.entries)+1)
	l.entries[id] = &pubSubDeliveryEntry{channel: channel, phase: phase}
	return id
}

func (l *PubSubDeliveryLedger) Result(id string, subscribers int64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entries[id]
	e.subscribers, e.err, e.completed = subscribers, err, true
}

func (l *PubSubDeliveryLedger) Receive(channel, id string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entries[id]
	if e == nil {
		l.unknown = append(l.unknown, channel+"="+id)
		return
	}
	if e.channel != channel {
		e.wrong = append(e.wrong, channel+"="+id)
		return
	}
	e.received++
}

// PubSubDeliveryReport summarizes deliveries for one phase of a scenario.
type PubSubDeliveryReport struct {
	Attempts, Published, Received                         int
	Missing, Duplicates, Unexpected, Errors, NoSubscriber []string
}

func (l *PubSubDeliveryLedger) Report(phase string) PubSubDeliveryReport {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := PubSubDeliveryReport{Unexpected: append([]string(nil), l.unknown...)}
	for id, e := range l.entries {
		if e.phase != phase {
			continue
		}
		r.Attempts++
		r.Received += e.received
		r.Unexpected = append(r.Unexpected, e.wrong...)
		if e.received > 1 {
			r.Duplicates = append(r.Duplicates, fmt.Sprintf("%s (x%d)", id, e.received))
		}
		switch {
		case !e.completed:
			r.Errors = append(r.Errors, id+": pending")
		case e.err != nil:
			r.Errors = append(r.Errors, fmt.Sprintf("%s: %v", id, e.err))
		default:
			r.Published++
			if e.subscribers == 0 {
				r.NoSubscriber = append(r.NoSubscriber, id)
			}
			if e.received == 0 {
				r.Missing = append(r.Missing, id)
			}
		}
	}
	for _, ids := range [][]string{r.Errors, r.Missing, r.Duplicates, r.Unexpected, r.NoSubscriber} {
		sort.Strings(ids)
	}
	return r
}

// Trace gives per-ID wire results and observed deliveries for reproducible
// diagnostics. Large fault-window traces are only requested in debug mode.
func (l *PubSubDeliveryLedger) Trace(phase string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var trace []string
	for id, e := range l.entries {
		if e.phase == phase {
			trace = append(trace, fmt.Sprintf("%s recipients=%d error=%v received=%d wrong=%v", id, e.subscribers, e.err, e.received, e.wrong))
		}
	}
	sort.Strings(trace)
	return trace
}

// Complete requires every attempted publish to succeed and be observed once
// on its intended channel. Fault-window results can be reported separately.
func (r PubSubDeliveryReport) Complete() bool {
	return r.Attempts > 0 && r.Attempts == r.Published && len(r.Missing)+len(r.Duplicates)+len(r.Unexpected) == 0
}
