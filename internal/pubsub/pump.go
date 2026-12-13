package pubsub

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
)

// pumpMode records which consumer view was started over Events; the two
// are mutually exclusive.
type pumpMode uint8

const (
	pumpNone pumpMode = iota
	pumpMessages
	pumpAll
)

// pump receives from events. For each event that filter accepts, pump
// sends the value that filter returns to out. pump closes out and
// returns when events is closed. The handle closes done when it closes.
// If done is closed during a send, pump stops the send, closes out and
// returns.
//
// A sendTimeout of 0 or less makes each send wait until the consumer
// receives the value or done is closed. While a send waits, pump
// receives nothing from events, so the events buffer of the handle
// fills. A positive sendTimeout makes pump drop an event that the
// consumer does not receive within sendTimeout. pump adds 1 to drops
// only for a dropped *Message. pump passes each drop to a
// ThrottledLogger with the interval logInterval, which writes at most
// one line per logInterval.
func pump[T any](
	events <-chan any, done <-chan struct{}, out chan T,
	sendTimeout, logInterval time.Duration, drops *atomic.Uint64, filter func(any) (T, bool),
) {
	var timer *time.Timer
	if sendTimeout > 0 {
		timer = time.NewTimer(sendTimeout)
		timer.Stop()
	}
	dropLog := internal.NewThrottledLogger(logInterval, nil)
loop:
	for ev := range events {
		v, ok := filter(ev)
		if !ok {
			continue
		}
		if timer == nil {
			select {
			case out <- v:
			case <-done:
				break loop
			}
			continue
		}
		timer.Reset(sendTimeout)
		select {
		case out <- v:
			timer.Stop()
		case <-done:
			break loop
		case <-timer.C:
			if _, ok := ev.(*Message); ok {
				drops.Add(1)
			}
			dropLog.Printf(context.Background(),
				"redis: pubsub: dropped a message to a slow consumer (send timed out after %s, see WithChannelSendTimeout)",
				sendTimeout)
		}
	}
	close(out)
}

// messageFilter selects the Channel view: messages only.
func messageFilter(ev any) (*Message, bool) {
	msg, ok := ev.(*Message)
	return msg, ok
}

// allEventsFilter selects the ChannelWithSubscriptions view: messages
// and subscription confirmations; pongs and error replies are filtered
// out (the channel views auto-recover; errors surface through Receive).
func allEventsFilter(ev any) (any, bool) {
	switch ev.(type) {
	case *Pong, error:
		return nil, false
	}
	return ev, true
}
