package redis

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// Maintenance-aware health probes for MultiDB members with Smart Client
// Handoff (maintenance notifications) enabled. The member client reports
// InMaintenance(); MultiDBOptions.MaintenanceMode decides what a probe does
// with it:
//
//   - MultiDBMaintenanceIgnoreTimeouts (default): a probe that fails only by
//     timing out while the member is in maintenance records nothing on the
//     breaker. Other errors, successes and fail-back-only (lag-aware)
//     failures are recorded as usual.
//   - MultiDBMaintenanceUnhealthy: the member is unhealthy without running
//     its checks, recorded like any failed probe.

// memberMaintCapable reports whether a member client runs maintenance
// notifications, i.e. whether InMaintenance can ever be true. Probes of
// other members are unchanged.
func memberMaintCapable(db *multidbDatabase) bool {
	if db.c != nil {
		return db.c.GetMaintNotificationsManager() != nil
	}
	if db.cc != nil {
		cfg := db.cc.opt.MaintNotificationsConfig
		return cfg != nil && cfg.Mode != maintnotifications.ModeDisabled
	}
	return false
}

// inMaintenance reports the member client's InMaintenance.
func (db *multidbDatabase) inMaintenance() bool {
	if !db.maintCapable {
		return false
	}
	if db.cc != nil {
		return db.cc.InMaintenance()
	}
	return db.c.InMaintenance()
}

// maintUnhealthy reports that a probe must fail without running the checks:
// Unhealthy mode and the member is in maintenance.
func (db *multidbDatabase) maintUnhealthy() bool {
	return db.maintMode == MultiDBMaintenanceUnhealthy && db.inMaintenance()
}

// multidbMaintNeutralErr reports whether a failed check result may be
// neutral while the member is in maintenance: a timeout. deadline reports
// that the check's context expired (the probe's own context: a caller
// cancel or deadline is filtered out before), which covers the late pass.
// Dial errors are never neutral, dial timeouts included: an unreachable
// endpoint must not be hidden. Refused, EOF/reset, LOADING and other server
// errors are not timeouts, so they count.
func multidbMaintNeutralErr(err error, deadline bool) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return false
	}
	if deadline || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	_, timeout := isTimeoutError(err)
	return timeout
}

// multidbProbePass is the per-pass state shared by the wrapped checks of one
// probe. timedOut is set by a failure multidbMaintNeutralErr accepts;
// hardFail by one that must be recorded even in maintenance (a fail-back-only
// check, or an error multidbMaintNeutralErr rejects).
type multidbProbePass struct {
	parent   context.Context // the caller's context, not the probe's
	timedOut atomic.Bool
	hardFail atomic.Bool
}

type multidbProbePassKey struct{}

// classify records the outcome of one check call. ctx is the context the
// check ran with.
func (p *multidbProbePass) classify(ctx context.Context, ok bool, err error, failbackOnly bool) {
	if p.parent.Err() != nil {
		// Caller canceled: the verdict is discarded anyway.
		return
	}
	deadline := errors.Is(ctx.Err(), context.DeadlineExceeded)
	if ok && !deadline {
		return
	}
	if !deadline && errors.Is(ctx.Err(), context.Canceled) &&
		(err == nil || errors.Is(err, context.Canceled)) {
		// A sibling check failed first and canceled this one, and the result
		// says nothing else.
		return
	}
	if failbackOnly || !multidbMaintNeutralErr(err, deadline) {
		p.hardFail.Store(true)
		return
	}
	p.timedOut.Store(true)
}

// multidbMaintCheck wraps a check so its failures can be classified. It
// forwards Config and FailbackOnly so policies and MultiDB see the same probe
// settings and markers.
type multidbMaintCheck struct {
	inner        MultiDBHealthCheck
	failbackOnly bool
}

func (w multidbMaintCheck) CheckHealth(ctx context.Context, client *Client) (bool, error) {
	ok, err := w.inner.CheckHealth(ctx, client)
	w.classify(ctx, ok, err)
	return ok, err
}

func (w multidbMaintCheck) CheckClusterHealth(ctx context.Context, client *ClusterClient) (bool, error) {
	ok, err := w.inner.CheckClusterHealth(ctx, client)
	w.classify(ctx, ok, err)
	return ok, err
}

func (w multidbMaintCheck) classify(ctx context.Context, ok bool, err error) {
	if p, _ := ctx.Value(multidbProbePassKey{}).(*multidbProbePass); p != nil {
		p.classify(ctx, ok, err, w.failbackOnly)
	}
}

func (w multidbMaintCheck) Config() MultiDBHealthCheckConfig {
	return MultiDBHealthCheckConfig(multidbProbeConfig(w.inner))
}

func (w multidbMaintCheck) FailbackOnly() bool { return w.failbackOnly }

// runPass runs the policy over checks and reports whether an unhealthy
// verdict is neutral. ctx is the probe's context, parent the caller's.
//
// Members without maintenance notifications run the plain policy. Otherwise
// Unhealthy mode fails a member in maintenance without running the checks,
// and the default mode wraps the checks so a failure in maintenance can be
// classified. Only checks that returned before the policy did are counted: a
// policy that stops at the first failure (the default) cancels the rest, so a
// fail-back-only check still running then does not make the pass count.
func (db *multidbDatabase) runPass(ctx, parent context.Context, checks []MultiDBHealthCheck) (healthy, neutral bool) {
	if !db.maintCapable {
		return db.runPolicy(ctx, checks), false
	}
	if db.maintUnhealthy() {
		return false, false
	}
	pass := &multidbProbePass{parent: parent}
	wrapped := make([]MultiDBHealthCheck, len(checks))
	for i, hc := range checks {
		wrapped[i] = multidbMaintCheck{inner: hc, failbackOnly: isFailbackOnly(hc)}
	}
	// Sample before and after: a MIGRATING processed by the probe's own
	// connection opens the window during the pass.
	before := db.inMaintenance()
	healthy = db.runPolicy(context.WithValue(ctx, multidbProbePassKey{}, pass), wrapped)
	if healthy && ctx.Err() == nil {
		return true, false
	}
	inMaint := before || db.inMaintenance()
	// Neutral needs a timeout: a check that timed out, or the probe's own
	// deadline passing (late pass). A policy that fails without a failing
	// check is recorded.
	timedOut := pass.timedOut.Load() || errors.Is(ctx.Err(), context.DeadlineExceeded)
	return healthy, db.maintMode != MultiDBMaintenanceUnhealthy && inMaint && timedOut && !pass.hardFail.Load()
}

// checkHealthNoRecordNeutral is checkHealthyNoRecord that also reports whether
// an unhealthy verdict is neutral (failed while the member is in maintenance).
func (db *multidbDatabase) checkHealthNoRecordNeutral(parent context.Context, timeout time.Duration, checks []MultiDBHealthCheck) (healthy, neutral bool) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	healthy, neutral = db.runPass(ctx, parent, checks)
	if parent.Err() != nil {
		return false, false
	}
	if ctx.Err() != nil {
		healthy = false
	}
	return healthy, !healthy && neutral
}
