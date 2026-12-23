package redis

import (
	"testing"
	"time"
)

// A negative HeartbeatFrequency reaches time.NewTicker in the heartbeat
// goroutine, which panics and takes the process down. init must treat it
// like the zero value and fall back to the default.
func TestRingOptionsInitNegativeHeartbeatFrequency(t *testing.T) {
	opt := &RingOptions{HeartbeatFrequency: -time.Second}
	opt.init()
	if opt.HeartbeatFrequency != 500*time.Millisecond {
		t.Fatalf("HeartbeatFrequency = %v, want default 500ms", opt.HeartbeatFrequency)
	}
}
