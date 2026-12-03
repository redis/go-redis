package maintnotifications

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/push"
)

type windowClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *windowClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *windowClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// newWindowTestManager returns a manager on a fake clock and a func that
// feeds one notification through its push handler. With the default config
// the grace is 20s (2 x RelaxedTimeout) and the max 60s.
func newWindowTestManager(t *testing.T, cfg *Config) (*Manager, *windowClock, func(...interface{})) {
	t.Helper()
	if cfg == nil {
		cfg = DefaultConfig()
	}
	m, err := NewManager(&MockClient{options: &MockOptions{}}, &countingPool{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	clk := &windowClock{t: time.Unix(1_000_000, 0)}
	m.window.now = clk.now
	h := &NotificationHandler{manager: m, operationsManager: m}
	notify := func(n ...interface{}) {
		_ = h.HandlePushNotification(context.Background(), push.NotificationHandlerContext{}, n)
	}
	return m, clk, notify
}

func expectOpen(t *testing.T, m *Manager, want bool, what string) {
	t.Helper()
	if got := m.InMaintenance(); got != want {
		t.Fatalf("%s: InMaintenance=%v, want %v", what, got, want)
	}
}

func TestInMaintenanceStartAndDone(t *testing.T) {
	for _, pair := range [][2]string{
		{NotificationMigrating, NotificationMigrated},
		{NotificationFailingOver, NotificationFailedOver},
		{NotificationSMigrating, NotificationSMigrated},
	} {
		m, clk, notify := newWindowTestManager(t, nil)
		expectOpen(t, m, false, "before any notification")
		notify(pair[0], int64(1), int64(5), []interface{}{"1"})
		expectOpen(t, m, true, pair[0])
		notify(pair[1], int64(2), []interface{}{"1"})
		expectOpen(t, m, true, pair[1]+" grace")
		clk.advance(20 * time.Second)
		expectOpen(t, m, false, pair[1]+" after grace")
	}
}

func TestInMaintenanceDedupAcrossConnections(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	// The same MIGRATING reaches 5 connections.
	for i := 0; i < 5; i++ {
		notify(NotificationMigrating, int64(7), int64(5), []interface{}{"1"})
	}
	notify(NotificationMigrated, int64(8), []interface{}{"1"})
	clk.advance(19 * time.Second)
	expectOpen(t, m, true, "within grace after one MIGRATED")
	clk.advance(time.Second)
	expectOpen(t, m, false, "after grace (a per-connection count would stay open to the cap)")

	// A stale copy of the same MIGRATING on a cold connection.
	notify(NotificationMigrating, int64(7), int64(5), []interface{}{"1"})
	expectOpen(t, m, false, "stale duplicate MIGRATING")
}

func TestInMaintenanceGraceBridgesSteps(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	notify(NotificationMigrating, int64(1))
	notify(NotificationMigrated, int64(2))
	clk.advance(15 * time.Second) // gap shorter than grace
	expectOpen(t, m, true, "gap between steps")
	notify(NotificationFailingOver, int64(3))
	clk.advance(30 * time.Second) // past the first grace, start still active
	expectOpen(t, m, true, "FAILING_OVER")
	notify(NotificationFailedOver, int64(4))
	clk.advance(19 * time.Second)
	expectOpen(t, m, true, "FAILED_OVER grace")
	clk.advance(time.Second)
	expectOpen(t, m, false, "after grace")
}

func TestInMaintenanceMovingDeadline(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	notify(NotificationMoving, int64(1), int64(15), "10.0.0.2:6379")
	expectOpen(t, m, true, "MOVING")
	clk.advance(10 * time.Second)
	// A late copy of the same MOVING does not extend the window.
	notify(NotificationMoving, int64(1), int64(15), "10.0.0.2:6379")
	clk.advance(24 * time.Second) // t0+34s < 15s + 20s grace
	expectOpen(t, m, true, "MOVING within timeS + grace")
	clk.advance(time.Second)
	expectOpen(t, m, false, "MOVING after timeS + grace")

	notify(NotificationMoving, int64(9))
	expectOpen(t, m, false, "malformed MOVING")
}

func TestInMaintenanceLostDoneCap(t *testing.T) {
	for _, tc := range []struct {
		cfg *Config
		max time.Duration
	}{
		{nil, 60 * time.Second},
		{&Config{RelaxedTimeout: 10 * time.Second, MaintenanceWindowMax: 30 * time.Second}, 30 * time.Second},
	} {
		m, clk, notify := newWindowTestManager(t, tc.cfg)
		notify(NotificationMigrating, int64(1))
		clk.advance(tc.max - time.Second)
		expectOpen(t, m, true, "before the cap")
		clk.advance(time.Second)
		expectOpen(t, m, false, "at the cap (no grace)")
	}
}

func TestInMaintenanceDistinctStarts(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	notify(NotificationMigrating, int64(1))
	notify(NotificationMigrating, int64(2))
	notify(NotificationMigrated, int64(3))
	clk.advance(30 * time.Second)
	expectOpen(t, m, true, "one of two starts done")
	notify(NotificationMigrated, int64(4))
	clk.advance(20 * time.Second)
	expectOpen(t, m, false, "both done, grace passed")
}

func TestInMaintenanceDoneWithoutStart(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	notify(NotificationMigrated, int64(1))
	notify(NotificationFailedOver, int64(2))
	expectOpen(t, m, true, "grace after a lone done")
	clk.advance(20 * time.Second)
	expectOpen(t, m, false, "after grace")
	// The count did not go negative: one start opens the window.
	notify(NotificationMigrating, int64(3))
	clk.advance(30 * time.Second)
	expectOpen(t, m, true, "start after lone dones")
}

func TestInMaintenanceNoSeqIDNotDeduped(t *testing.T) {
	m, clk, notify := newWindowTestManager(t, nil)
	notify(NotificationMigrating)
	notify(NotificationMigrating, "bad")
	notify(NotificationMigrated, int64(1))
	clk.advance(30 * time.Second)
	expectOpen(t, m, true, "two starts without seqID, one done")
}

// newSeenTestWindow returns a bare window (grace 20s, max 60s) on a fake clock.
func newSeenTestWindow(connMaxIdle time.Duration) (*maintenanceWindow, *windowClock) {
	clk := &windowClock{t: time.Unix(1_000_000, 0)}
	w := newMaintenanceWindow(DefaultConfig(), connMaxIdle)
	w.now = clk.now
	return w, clk
}

// staleCopyIgnored runs MIGRATING seq 1 + MIGRATED, waits for the grace to
// pass, then replays MIGRATING seq 1 after the given delay and reports
// whether the window stayed closed.
func staleCopyIgnored(w *maintenanceWindow, clk *windowClock, after time.Duration) bool {
	w.observe(NotificationMigrating, []interface{}{NotificationMigrating, int64(1)})
	w.observe(NotificationMigrated, []interface{}{NotificationMigrated, int64(2)})
	clk.advance(after)
	if w.open() {
		return false
	}
	w.observe(NotificationMigrating, []interface{}{NotificationMigrating, int64(1)})
	return !w.open()
}

func TestInMaintenanceSeenRetention(t *testing.T) {
	// Default ConnMaxIdleTime (30m): 25 min later, a stale copy is ignored.
	w, clk := newSeenTestWindow(30 * time.Minute)
	if !staleCopyIgnored(w, clk, 25*time.Minute) {
		t.Fatal("stale copy after 25m reopened the window")
	}
	// After retention (30m + max + grace) it counts again (documented limit).
	w, clk = newSeenTestWindow(30 * time.Minute)
	if staleCopyIgnored(w, clk, 32*time.Minute) {
		t.Fatal("copy after retention was still deduplicated")
	}
	// ConnMaxIdleTime 45m: retention covers 44 min.
	w, clk = newSeenTestWindow(45 * time.Minute)
	if !staleCopyIgnored(w, clk, 44*time.Minute) {
		t.Fatal("ConnMaxIdleTime 45m: stale copy after 44m reopened the window")
	}
	// Disabled ConnMaxIdleTime: 1h.
	w, clk = newSeenTestWindow(-1)
	if w.retention != time.Hour+80*time.Second {
		t.Fatalf("retention=%v, want 1h + max + grace", w.retention)
	}
	if !staleCopyIgnored(w, clk, 59*time.Minute) {
		t.Fatal("disabled ConnMaxIdleTime: stale copy after 59m reopened the window")
	}
	// A small ConnMaxIdleTime is floored at 30m.
	if w, _ := newSeenTestWindow(time.Minute); w.retention != 30*time.Minute+80*time.Second {
		t.Fatalf("retention=%v, want 30m + max + grace", w.retention)
	}
}

func TestInMaintenanceSeenCap(t *testing.T) {
	w, _ := newSeenTestWindow(30 * time.Minute)
	w.seenCap = 3
	for i := int64(1); i <= 5; i++ {
		w.observe(NotificationMigrating, []interface{}{NotificationMigrating, i})
	}
	if len(w.seen) != 3 || len(w.order) != 3 {
		t.Fatalf("seen=%d order=%d, want 3", len(w.seen), len(w.order))
	}
	for _, evicted := range []int64{1, 2} {
		if _, ok := w.seen[maintenanceWindowKey{NotificationMigrating, evicted}]; ok {
			t.Fatalf("seq %d not evicted", evicted)
		}
	}
	if _, ok := w.seen[maintenanceWindowKey{NotificationMigrating, 5}]; !ok {
		t.Fatal("newest key evicted")
	}
}

func TestInMaintenanceSeenPruneInterval(t *testing.T) {
	w, clk := newSeenTestWindow(30 * time.Minute)
	for i := int64(1); i <= 100; i++ {
		w.observe(NotificationMigrating, []interface{}{NotificationMigrating, i})
	}
	if w.prunes != 1 {
		t.Fatalf("prunes=%d after 100 notifications in one interval, want 1", w.prunes)
	}
	clk.advance(59 * time.Second)
	w.observe(NotificationMigrated, []interface{}{NotificationMigrated, int64(500)})
	if w.prunes != 1 {
		t.Fatalf("prunes=%d before the interval passed, want 1", w.prunes)
	}
	clk.advance(32 * time.Minute) // past retention
	w.observe(NotificationMigrated, []interface{}{NotificationMigrated, int64(501)})
	if w.prunes != 2 || len(w.seen) != 1 || len(w.order) != 1 {
		t.Fatalf("prunes=%d seen=%d order=%d, want 2 1 1", w.prunes, len(w.seen), len(w.order))
	}
}

func TestInMaintenanceNilManager(t *testing.T) {
	var m *Manager
	if m.InMaintenance() {
		t.Fatal("nil manager in maintenance")
	}
}

func TestMaintenanceWindowConfig(t *testing.T) {
	d := DefaultConfig().ApplyDefaults()
	if d.MaintenanceWindowGrace != 20*time.Second || d.MaintenanceWindowMax != 60*time.Second {
		t.Fatalf("defaults: grace=%v max=%v, want 20s 60s", d.MaintenanceWindowGrace, d.MaintenanceWindowMax)
	}
	c := (&Config{PostHandoffRelaxedDuration: 5 * time.Second}).ApplyDefaults()
	if c.MaintenanceWindowGrace != 5*time.Second {
		t.Fatalf("grace=%v, want PostHandoffRelaxedDuration 5s", c.MaintenanceWindowGrace)
	}
	c = (&Config{MaintenanceWindowGrace: 3 * time.Second, MaintenanceWindowMax: 2 * time.Minute}).ApplyDefaults()
	if c.MaintenanceWindowGrace != 3*time.Second || c.MaintenanceWindowMax != 2*time.Minute {
		t.Fatalf("explicit values not kept: grace=%v max=%v", c.MaintenanceWindowGrace, c.MaintenanceWindowMax)
	}
	if cl := c.Clone(); cl.MaintenanceWindowGrace != c.MaintenanceWindowGrace || cl.MaintenanceWindowMax != c.MaintenanceWindowMax {
		t.Fatal("Clone dropped the window fields")
	}

	bad := DefaultConfig().ApplyDefaults()
	bad.MaintenanceWindowGrace = -1
	if err := bad.Validate(); !errors.Is(err, ErrInvalidMaintenanceWindowGrace) {
		t.Fatalf("negative grace: %v", err)
	}
	bad = DefaultConfig().ApplyDefaults()
	bad.MaintenanceWindowMax = -1
	if err := bad.Validate(); !errors.Is(err, ErrInvalidMaintenanceWindowMax) {
		t.Fatalf("negative max: %v", err)
	}
	if err := DefaultConfig().ApplyDefaults().Validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
}
