package maintnotifications

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal"
)

// defaultMaintenanceWindowMax caps a window opened by a start notification
// with no done notification.
const defaultMaintenanceWindowMax = 60 * time.Second

// defaultMaintenanceWindowGrace is the grace used when neither
// MaintenanceWindowGrace, PostHandoffRelaxedDuration nor RelaxedTimeout is
// set (2 x the default RelaxedTimeout).
const defaultMaintenanceWindowGrace = 20 * time.Second

// Seen-set bounds. An idle connection can hold a buffered notification until
// the pool drops it for idleness (ConnMaxIdleTime), so (type, seqID) keys are
// kept at least that long: a stale copy processed later is then ignored.
const (
	// minSeenRetention is the floor: the default ConnMaxIdleTime.
	minSeenRetention = 30 * time.Minute
	// noIdleLimitSeenRetention is used when ConnMaxIdleTime is disabled.
	noIdleLimitSeenRetention = time.Hour
	// defaultSeenCap bounds the seen set; the oldest keys go first.
	defaultSeenCap = 4096
	// seenPruneInterval limits pruning by age to once per interval.
	seenPruneInterval = time.Minute
)

// seenRetention returns how long seqIDs are kept for a client whose
// ConnMaxIdleTime is connMaxIdle (<= 0: idle connections are never dropped).
func seenRetention(connMaxIdle, maxDur, grace time.Duration) time.Duration {
	base := noIdleLimitSeenRetention
	if connMaxIdle > 0 {
		base = max(minSeenRetention, connMaxIdle)
	}
	return base + maxDur + grace
}

type seenEntry struct {
	key maintenanceWindowKey
	at  time.Time
}

// maintenanceWindowKey identifies one maintenance event. The server sends the
// same notification, with the same seqID, on every connection, and each
// connection processes it when it is next used.
type maintenanceWindowKey struct {
	typ   string
	seqID int64
}

// maintenanceWindow tracks whether a client is in a maintenance window.
//
//   - MIGRATING, FAILING_OVER and SMIGRATING are starts; MIGRATED, FAILED_OVER
//     and SMIGRATED are dones. Each is counted once per (type, seqID).
//   - The window is open while distinct starts outnumber distinct dones, up
//     to max after the latest start (a lost done). Starts and dones are not
//     paired: whether a done reuses its start's seqID or shard IDs is
//     unverified, so only the counts are compared.
//   - A done keeps the window open for grace, while the node settles and
//     until the next maintenance step starts.
//   - MOVING has no done: the window stays open until now + timeS + grace.
//
// Stale notifications buffered on idle connections (e.g. on a passive MultiDB
// member) are only deduplicated here, not drained.
// TODO(multidb-sch): retire idle connections after a MOVING window on passive
// members (WP3, dropped from the POC).
type maintenanceWindow struct {
	mu sync.Mutex
	// active is distinct starts minus distinct dones. Never negative.
	active int
	// expiry is the hard end of a window held open by starts.
	expiry time.Time
	// graceUntil is the end of the grace after the latest done.
	graceUntil time.Time
	// movingUntil is the latest MOVING deadline plus grace.
	movingUntil time.Time
	// seen holds processed (type, seqID) keys and when they were first seen;
	// order holds the same keys oldest first, for pruning and eviction.
	seen      map[maintenanceWindowKey]time.Time
	order     []seenEntry
	lastPrune time.Time
	prunes    int // test seam: age prunes run

	grace     time.Duration
	max       time.Duration
	retention time.Duration
	seenCap   int
	now       func() time.Time // test seam
}

// newMaintenanceWindow builds a window from cfg. connMaxIdle is the client's
// ConnMaxIdleTime (<= 0: disabled); it sets how long seqIDs are kept.
func newMaintenanceWindow(cfg *Config, connMaxIdle time.Duration) *maintenanceWindow {
	var grace, maxDur time.Duration
	if cfg != nil {
		grace = cfg.MaintenanceWindowGrace
		if grace <= 0 {
			grace = cfg.PostHandoffRelaxedDuration
		}
		if grace <= 0 {
			grace = 2 * cfg.RelaxedTimeout
		}
		maxDur = cfg.MaintenanceWindowMax
	}
	if grace <= 0 {
		grace = defaultMaintenanceWindowGrace
	}
	if maxDur <= 0 {
		maxDur = defaultMaintenanceWindowMax
	}
	return &maintenanceWindow{
		seen:      make(map[maintenanceWindowKey]time.Time),
		grace:     grace,
		max:       maxDur,
		retention: seenRetention(connMaxIdle, maxDur, grace),
		seenCap:   defaultSeenCap,
		now:       time.Now,
	}
}

// open reports whether the window is open now.
func (w *maintenanceWindow) open() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expireLocked(now)
	return w.active > 0 || now.Before(w.movingUntil) || now.Before(w.graceUntil)
}

// expireLocked drops the start count once max has passed since the latest
// start. No grace: the done was lost.
func (w *maintenanceWindow) expireLocked(now time.Time) {
	if w.active > 0 && !now.Before(w.expiry) {
		w.active = 0
		if internal.LogLevel.DebugOrAbove() {
			internal.Logger.Printf(context.Background(),
				"maintnotifications: maintenance window closed after %v without a done notification", w.max)
		}
	}
}

// pruneLocked drops keys older than retention, at most once per
// seenPruneInterval. Keys are appended in time order, so it pops from the
// front.
func (w *maintenanceWindow) pruneLocked(now time.Time) {
	if !w.lastPrune.IsZero() && now.Sub(w.lastPrune) < seenPruneInterval {
		return
	}
	w.lastPrune = now
	w.prunes++
	i := 0
	for i < len(w.order) && now.Sub(w.order[i].at) > w.retention {
		delete(w.seen, w.order[i].key)
		i++
	}
	w.order = w.order[i:]
}

// firstLocked reports whether (typ, seqID) is new and records it. A
// notification without a seqID is always new. A key evicted or pruned
// (older than retention) counts again when it comes back.
func (w *maintenanceWindow) firstLocked(now time.Time, typ string, notification []interface{}) bool {
	w.pruneLocked(now)
	if len(notification) < 2 {
		return true
	}
	seqID, ok := notification[1].(int64)
	if !ok {
		return true
	}
	key := maintenanceWindowKey{typ: typ, seqID: seqID}
	if _, dup := w.seen[key]; dup {
		return false
	}
	for len(w.seen) >= w.seenCap && len(w.order) > 0 {
		delete(w.seen, w.order[0].key)
		w.order = w.order[1:]
	}
	w.seen[key] = now
	w.order = append(w.order, seenEntry{key: key, at: now})
	return true
}

// observe updates the window from one notification.
func (w *maintenanceWindow) observe(notificationType string, notification []interface{}) {
	var kind int
	switch notificationType {
	case NotificationMigrating, NotificationFailingOver, NotificationSMigrating:
		kind = 1
	case NotificationMigrated, NotificationFailedOver, NotificationSMigrated:
		kind = 2
	case NotificationMoving:
		kind = 3
	default:
		return
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expireLocked(now)
	if !w.firstLocked(now, notificationType, notification) {
		return
	}
	switch kind {
	case 1:
		w.active++
		if exp := now.Add(w.max); exp.After(w.expiry) {
			w.expiry = exp
		}
	case 2:
		if w.active > 0 {
			w.active--
		}
		if g := now.Add(w.grace); g.After(w.graceUntil) {
			w.graceUntil = g
		}
	case 3:
		// ["MOVING", seqID, timeS, endpoint]
		if len(notification) < 3 {
			return
		}
		timeS, ok := notification[2].(int64)
		if !ok || timeS <= 0 {
			return
		}
		if until := now.Add(time.Duration(timeS)*time.Second + w.grace); until.After(w.movingUntil) {
			w.movingUntil = until
		}
	}
}

// InMaintenance reports whether the client is in a maintenance window: a
// MIGRATING, FAILING_OVER or SMIGRATING not yet matched by a done
// notification (capped at MaintenanceWindowMax), MaintenanceWindowGrace after
// a done notification, or a MOVING whose timeS plus grace has not passed. A
// nil manager is never in maintenance.
func (hm *Manager) InMaintenance() bool {
	if hm == nil || hm.window == nil {
		return false
	}
	return hm.window.open()
}
