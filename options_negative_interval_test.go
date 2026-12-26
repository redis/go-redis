package redis

import (
	"testing"
	"time"
)

// DialerRetryTimeout is documented as "Values <= 0 use the default", and
// the URL parser rejects a negative dialer_retry_timeout outright. A
// negative value set directly on the options must select the default too,
// not stay negative in the initialized options.
func TestNegativeDialerRetryTimeoutUsesDefault(t *testing.T) {
	o := &Options{DialerRetryTimeout: -time.Second}
	o.init()
	if o.DialerRetryTimeout != 100*time.Millisecond {
		t.Errorf("Options DialerRetryTimeout = %s, want 100ms default", o.DialerRetryTimeout)
	}

	co := &ClusterOptions{DialerRetryTimeout: -time.Second}
	co.init()
	if co.DialerRetryTimeout != 100*time.Millisecond {
		t.Errorf("ClusterOptions DialerRetryTimeout = %s, want 100ms default", co.DialerRetryTimeout)
	}
	if got := co.clientOptions().DialerRetryTimeout; got != 100*time.Millisecond {
		t.Errorf("node DialerRetryTimeout = %s, want 100ms default", got)
	}
}

// ClusterStateReloadInterval has no documented disable value: a negative
// interval makes every clusterStateHolder.Get see the state as stale and
// trigger a lazy topology reload. It must select the default like 0 does.
func TestNegativeClusterStateReloadIntervalUsesDefault(t *testing.T) {
	o := &ClusterOptions{ClusterStateReloadInterval: -time.Second}
	o.init()
	if o.ClusterStateReloadInterval != 60*time.Second {
		t.Errorf("ClusterStateReloadInterval = %s, want 60s default", o.ClusterStateReloadInterval)
	}

	o = &ClusterOptions{StandaloneFallback: true, ClusterStateReloadInterval: -time.Second}
	o.init()
	if o.ClusterStateReloadInterval != 10*time.Second {
		t.Errorf("StandaloneFallback ClusterStateReloadInterval = %s, want 10s default", o.ClusterStateReloadInterval)
	}
}
