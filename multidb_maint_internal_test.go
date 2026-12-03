package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	imultidb "github.com/redis/go-redis/v9/internal/multidb"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/redis/go-redis/v9/push"
)

// schOptions returns standalone options with maintenance notifications on.
// NewClient does not dial, so no server is needed.
func schOptions() *Options {
	return &Options{
		Addr:                     "127.0.0.1:1",
		Protocol:                 3,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeEnabled},
	}
}

// pushMaint feeds one maintenance notification through c's push handler.
func pushMaint(t *testing.T, c *Client, n ...interface{}) {
	t.Helper()
	h := c.pushProcessor.GetHandler(n[0].(string))
	if h == nil {
		t.Fatalf("no %v handler", n[0])
	}
	_ = h.HandlePushNotification(context.Background(), push.NotificationHandlerContext{}, n)
}

func TestClientInMaintenance(t *testing.T) {
	off := NewClient(&Options{Addr: "127.0.0.1:1", MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}})
	defer off.Close()
	if off.InMaintenance() {
		t.Fatal("client without SCH in maintenance")
	}

	on := NewClient(schOptions())
	defer on.Close()
	if on.InMaintenance() {
		t.Fatal("in maintenance before any notification")
	}
	pushMaint(t, on, "MIGRATING", int64(1), int64(5), []interface{}{"1"})
	if !on.InMaintenance() {
		t.Fatal("MIGRATING did not put the client in maintenance")
	}
	// MIGRATED starts the grace period (closing is covered by the
	// maintnotifications window tests on a fake clock).
	pushMaint(t, on, "MIGRATED", int64(2), []interface{}{"1"})
	if !on.InMaintenance() {
		t.Fatal("MIGRATED ended maintenance without grace")
	}
}

func TestClusterClientInMaintenance(t *testing.T) {
	cc := NewClusterClient(&ClusterOptions{
		Addrs:                    []string{"127.0.0.1:1"},
		Protocol:                 3,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeEnabled},
	})
	defer cc.Close()
	var nodes []*clusterNode
	for _, addr := range []string{"127.0.0.1:2", "127.0.0.1:3"} {
		n, err := cc.nodes.GetOrCreate(addr)
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	if cc.InMaintenance() {
		t.Fatal("cluster in maintenance before any notification")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = cc.InMaintenance() }); allocs != 0 {
		t.Fatalf("InMaintenance allocated %v times per call, want 0", allocs)
	}
	pushMaint(t, nodes[1].Client, "SMIGRATING", int64(1), "1000")
	if !cc.InMaintenance() {
		t.Fatal("SMIGRATING on one node did not put the cluster in maintenance")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = cc.InMaintenance() }); allocs != 0 {
		t.Fatalf("InMaintenance allocated %v times per call in maintenance, want 0", allocs)
	}

	cc.Close()
	if cc.InMaintenance() {
		t.Fatal("closed cluster reported maintenance")
	}

	off := NewClusterClient(&ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	defer off.Close()
	if _, err := off.nodes.GetOrCreate("127.0.0.1:2"); err != nil {
		t.Fatal(err)
	}
	if off.InMaintenance() {
		t.Fatal("cluster without SCH in maintenance")
	}
}

func TestMultiDBMemberMaintCapable(t *testing.T) {
	core := newMultidbCore(&MultiDBOptions{CircuitBreakerConfig: &MultiDBCircuitBreakerConfig{}})
	for _, tc := range []struct {
		name string
		cfg  MultiDBClientConfig
		want bool
	}{
		{"standalone, SCH unset", MultiDBClientConfig{Options: &Options{Addr: "127.0.0.1:1"}}, false},
		{"standalone, SCH on", MultiDBClientConfig{Options: schOptions()}, true},
		{"cluster, SCH unset", MultiDBClientConfig{ClusterOptions: &ClusterOptions{Addrs: []string{"127.0.0.1:1"}}}, false},
		{"cluster, SCH on", MultiDBClientConfig{ClusterOptions: &ClusterOptions{
			Addrs:                    []string{"127.0.0.1:1"},
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeEnabled},
		}}, true},
	} {
		db, err := core.buildDatabase(&tc.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if db.maintCapable != tc.want {
			t.Errorf("%s: maintCapable=%v, want %v", tc.name, db.maintCapable, tc.want)
		}
		_ = db.closeClient()
	}
}

// --- probes ---

type maintTimeoutErr struct{}

func (maintTimeoutErr) Error() string   { return "i/o timeout" }
func (maintTimeoutErr) Timeout() bool   { return true }
func (maintTimeoutErr) Temporary() bool { return true }

var _ net.Error = maintTimeoutErr{}

// maintFuncCheck is a one-probe check driven by fn.
type maintFuncCheck struct {
	oneProbe
	fn func(ctx context.Context, c *Client) (bool, error)
}

func (c maintFuncCheck) CheckHealth(ctx context.Context, cl *Client) (bool, error) {
	return c.fn(ctx, cl)
}

func (c maintFuncCheck) CheckClusterHealth(ctx context.Context, _ *ClusterClient) (bool, error) {
	return c.fn(ctx, nil)
}

// maintFailbackCheck is a fail-back-only (lag-aware style) check.
type maintFailbackCheck struct{ maintFuncCheck }

func (maintFailbackCheck) FailbackOnly() bool { return true }

func fixedCheck(ok bool, err error) maintFuncCheck {
	return maintFuncCheck{fn: func(context.Context, *Client) (bool, error) { return ok, err }}
}

var (
	timeoutCheck     = fixedCheck(false, maintTimeoutErr{})
	refusedCheck     = fixedCheck(false, &net.OpError{Op: "dial", Err: errors.New("connection refused")})
	dialTimeoutCheck = fixedCheck(false, &net.OpError{Op: "dial", Net: "tcp", Err: maintTimeoutErr{}})
	loadingCheck     = fixedCheck(false, errors.New("LOADING Redis is loading the dataset in memory"))
	okCheck          = fixedCheck(true, nil)
	// latePass ignores its context and passes after the probe deadline.
	latePass = maintFuncCheck{fn: func(ctx context.Context, _ *Client) (bool, error) {
		<-ctx.Done()
		return true, nil
	}}
	// slowTimeoutCheck times out only once its context ends, so a sibling
	// failure lands first.
	slowTimeoutCheck = maintFuncCheck{fn: func(ctx context.Context, _ *Client) (bool, error) {
		<-ctx.Done()
		return false, maintTimeoutErr{}
	}}
)

// hcRecorder records health-check metrics.
type hcRecorder struct {
	fdOtelRecorder
	mu    sync.Mutex
	calls []bool
}

func (r *hcRecorder) RecordMultiDBHealthCheck(_ context.Context, _ string, success bool, _ time.Duration) {
	r.mu.Lock()
	r.calls = append(r.calls, success)
	r.mu.Unlock()
}

func (r *hcRecorder) get() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.calls...)
}

// newMaintTestDB returns an SCH member whose breaker opens on one failure,
// optionally in maintenance, with a metrics recorder.
func newMaintTestDB(t *testing.T, mode MultiDBMaintenanceMode, inMaint bool) (*multidbDatabase, *hcRecorder) {
	t.Helper()
	c := NewClient(schOptions())
	t.Cleanup(func() { _ = c.Close() })
	if inMaint {
		pushMaint(t, c, "FAILING_OVER", int64(1))
	}
	rec := &hcRecorder{}
	db := &multidbDatabase{
		c:            c,
		cb:           imultidb.NewCircuitBreaker(imultidb.CircuitBreakerConfig{FailureThreshold: 1, SuccessThreshold: 1}),
		policy:       defaultMultiDBPolicy{},
		rec:          rec,
		maintCapable: true,
		maintMode:    mode,
	}
	return db, rec
}

func sameRec(got, want []bool) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestMultiDBMaintIgnoreErrors(t *testing.T) {
	cases := []struct {
		name     string
		inMaint  bool
		checks   []MultiDBHealthCheck
		wantOpen bool
		wantRec  []bool
	}{
		{"maint, timeout", true, []MultiDBHealthCheck{timeoutCheck}, false, nil},
		{"maint, deadline exceeded", true, []MultiDBHealthCheck{fixedCheck(false, context.DeadlineExceeded)}, false, nil},
		{"maint, refused", true, []MultiDBHealthCheck{refusedCheck}, true, []bool{false}},
		{"maint, dial timeout", true, []MultiDBHealthCheck{dialTimeoutCheck}, true, []bool{false}},
		{"maint, LOADING", true, []MultiDBHealthCheck{loadingCheck}, true, []bool{false}},
		{"maint, EOF", true, []MultiDBHealthCheck{fixedCheck(false, io.EOF)}, true, []bool{false}},
		{"maint, unhealthy without error", true, []MultiDBHealthCheck{fixedCheck(false, nil)}, true, []bool{false}},
		{"maint, timeout + refused", true, []MultiDBHealthCheck{slowTimeoutCheck, refusedCheck}, true, []bool{false}},
		{"maint, success", true, []MultiDBHealthCheck{okCheck}, false, []bool{true}},
		{"no maint, timeout", false, []MultiDBHealthCheck{timeoutCheck}, true, []bool{false}},
		{"no maint, refused", false, []MultiDBHealthCheck{refusedCheck}, true, []bool{false}},
		{"maint, fail-back-only failure", true, []MultiDBHealthCheck{maintFailbackCheck{timeoutCheck}}, true, []bool{false}},
		{"maint, PING timeout + lag failure", true, []MultiDBHealthCheck{slowTimeoutCheck, maintFailbackCheck{loadingCheck}}, true, []bool{false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, rec := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, tc.inMaint)
			db.probeWith(context.Background(), time.Second, tc.checks)
			if got := db.cb.State() == imultidb.CircuitOpen; got != tc.wantOpen {
				t.Fatalf("breaker open=%v, want %v", got, tc.wantOpen)
			}
			if got := rec.get(); !sameRec(got, tc.wantRec) {
				t.Fatalf("recorded metrics %v, want %v", got, tc.wantRec)
			}
		})
	}
}

func TestMultiDBMaintGatingProbeNeutral(t *testing.T) {
	db, rec := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, true)
	db.checks = []MultiDBHealthCheck{timeoutCheck}
	if db.probe(withGatingProbe(context.Background()), time.Second) {
		t.Fatal("gating probe with a failed check reported healthy")
	}
	if db.cb.State() != imultidb.CircuitClosed || len(rec.get()) != 0 {
		t.Fatalf("gating probe failure in maintenance recorded: breaker=%v", db.cb.State())
	}
}

func TestMultiDBMaintLatePass(t *testing.T) {
	db, rec := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, true)
	if db.probeWith(context.Background(), 20*time.Millisecond, []MultiDBHealthCheck{latePass}) {
		t.Fatal("late pass reported healthy")
	}
	if db.cb.State() != imultidb.CircuitClosed || len(rec.get()) != 0 {
		t.Fatalf("late pass in maintenance recorded: breaker=%v metrics=%v", db.cb.State(), rec.get())
	}

	db, _ = newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, false)
	db.probeWith(context.Background(), 20*time.Millisecond, []MultiDBHealthCheck{latePass})
	if db.cb.State() != imultidb.CircuitOpen {
		t.Fatal("late pass outside maintenance was not recorded as a failure")
	}
}

func TestMultiDBMaintCallerCanceled(t *testing.T) {
	for _, inMaint := range []bool{true, false} {
		db, rec := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, inMaint)
		ctx, cancel := context.WithCancel(context.Background())
		check := maintFuncCheck{fn: func(context.Context, *Client) (bool, error) {
			cancel()
			return false, context.Canceled
		}}
		if db.probeWith(ctx, time.Second, []MultiDBHealthCheck{check}) {
			t.Fatal("canceled probe reported healthy")
		}
		if db.cb.State() != imultidb.CircuitClosed || len(rec.get()) != 0 {
			t.Fatalf("inMaint=%v: caller cancel recorded: breaker=%v", inMaint, db.cb.State())
		}
	}
}

// firstCheckPolicy is a custom policy: it runs only the first check and reads
// probe settings and the marker through the interfaces MultiDB forwards.
type firstCheckPolicy struct {
	sawConfig, sawFailback bool
}

func (p *firstCheckPolicy) Execute(ctx context.Context, checks []MultiDBHealthCheck, c *Client) bool {
	if cc, ok := checks[0].(configurableMultiDBHealthCheck); ok && cc.Config().Probes == 1 {
		p.sawConfig = true
	}
	if len(checks) > 1 {
		p.sawFailback = isFailbackOnly(checks[1])
	}
	ok, _ := checks[0].CheckHealth(ctx, c)
	return ok
}

func (p *firstCheckPolicy) ExecuteCluster(ctx context.Context, checks []MultiDBHealthCheck, c *ClusterClient) bool {
	ok, _ := checks[0].CheckClusterHealth(ctx, c)
	return ok
}

func TestMultiDBMaintCustomPolicy(t *testing.T) {
	db, _ := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, true)
	pol := &firstCheckPolicy{}
	db.policy = pol
	db.probeWith(context.Background(), time.Second, []MultiDBHealthCheck{timeoutCheck, maintFailbackCheck{okCheck}})
	if db.cb.State() != imultidb.CircuitClosed {
		t.Fatal("custom policy: failure in maintenance was recorded")
	}
	if !pol.sawConfig || !pol.sawFailback {
		t.Fatalf("wrapped checks hide Config/FailbackOnly: config=%v failback=%v", pol.sawConfig, pol.sawFailback)
	}
}

// A custom check can read the member client's maintenance flag.
func TestMultiDBMaintCustomCheckReadsFlag(t *testing.T) {
	failInMaint := maintFuncCheck{fn: func(_ context.Context, c *Client) (bool, error) {
		if c.InMaintenance() {
			return false, errors.New("in maintenance")
		}
		return true, nil
	}}
	db, _ := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, false)
	if !db.probeWith(context.Background(), time.Second, []MultiDBHealthCheck{failInMaint}) {
		t.Fatal("check failed outside maintenance")
	}
	pushMaint(t, db.c, "MIGRATING", int64(1))
	if db.probeWith(context.Background(), time.Second, []MultiDBHealthCheck{failInMaint}) {
		t.Fatal("check did not see InMaintenance")
	}
}

func TestMultiDBMaintBackgroundPass(t *testing.T) {
	core := newMultidbCore(&MultiDBOptions{HealthCheckTimeout: time.Second})
	active := &multidbDatabase{id: 0, cb: imultidb.NewCircuitBreaker(imultidb.CircuitBreakerConfig{}), policy: defaultMultiDBPolicy{}, checks: []MultiDBHealthCheck{okCheck}}
	member, _ := newMaintTestDB(t, MultiDBMaintenanceIgnoreTimeouts, true)
	member.id = 1
	member.checks = []MultiDBHealthCheck{timeoutCheck}
	core.dbs[0], core.dbs[1] = active, member
	core.active.Store(0)

	core.runHealthChecksOnce(context.Background())
	if member.cb.State() != imultidb.CircuitClosed {
		t.Fatal("background passive probe: failure in maintenance was recorded")
	}
	core.active.Store(1)
	core.runHealthChecksOnce(context.Background())
	if member.cb.State() != imultidb.CircuitClosed {
		t.Fatal("background active probe: failure in maintenance was recorded")
	}
}

func TestMultiDBMaintStartupNotNeutral(t *testing.T) {
	for _, mode := range []MultiDBMaintenanceMode{MultiDBMaintenanceIgnoreTimeouts, MultiDBMaintenanceUnhealthy} {
		core := newMultidbCore(&MultiDBOptions{
			HealthCheckTimeout: time.Second,
			InitialDBState:     InitialDBStateOneAvailable,
			FailoverStrategy:   WeightBasedFailoverStrategy{},
		})
		good := &multidbDatabase{id: 0, weight: 1, cb: imultidb.NewCircuitBreaker(imultidb.CircuitBreakerConfig{}), policy: defaultMultiDBPolicy{}, checks: []MultiDBHealthCheck{okCheck}}
		member, _ := newMaintTestDB(t, mode, true)
		member.id, member.weight = 1, 2
		member.checks = []MultiDBHealthCheck{timeoutCheck}
		if mode == MultiDBMaintenanceUnhealthy {
			member.checks = []MultiDBHealthCheck{okCheck} // fails anyway
		}
		core.dbs[0], core.dbs[1] = good, member
		if err := core.initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		if member.cb.State() != imultidb.CircuitOpen || core.activeDatabaseID() != 0 {
			t.Fatalf("mode %s: member in maintenance passed startup: breaker=%v active=%d", mode, member.cb.State(), core.activeDatabaseID())
		}
	}
}

func TestMultiDBMaintUnhealthyMode(t *testing.T) {
	var calls atomic.Int32
	counting := maintFuncCheck{fn: func(context.Context, *Client) (bool, error) {
		calls.Add(1)
		return true, nil
	}}

	db, rec := newMaintTestDB(t, MultiDBMaintenanceUnhealthy, true)
	db.checks = []MultiDBHealthCheck{counting, maintFailbackCheck{counting}}
	if db.probe(context.Background(), time.Second) {
		t.Fatal("member in maintenance reported healthy")
	}
	if calls.Load() != 0 {
		t.Fatalf("checks ran %d times, want 0", calls.Load())
	}
	if db.cb.State() != imultidb.CircuitOpen || !sameRec(rec.get(), []bool{false}) {
		t.Fatalf("failure not recorded: breaker=%v metrics=%v", db.cb.State(), rec.get())
	}

	// The failover target probe rejects it, even with a fresh breaker.
	db.cb.Reset()
	if db.probe(withGatingProbe(context.Background()), time.Second) {
		t.Fatal("gating probe accepted a member in maintenance")
	}
	if db.cb.State() != imultidb.CircuitOpen {
		t.Fatal("gating probe failure not recorded")
	}
	if db.checkHealthyNoRecord(context.Background(), time.Second, db.checks) {
		t.Fatal("startup/fallback probe accepted a member in maintenance")
	}
	if calls.Load() != 0 {
		t.Fatalf("checks ran %d times, want 0", calls.Load())
	}

	// Outside maintenance the checks run as usual.
	db, _ = newMaintTestDB(t, MultiDBMaintenanceUnhealthy, false)
	db.checks = []MultiDBHealthCheck{counting}
	if !db.probe(context.Background(), time.Second) || calls.Load() != 1 {
		t.Fatalf("member outside maintenance: calls=%d", calls.Load())
	}
}

// TestMultiDBMaintUnhealthyFailoverSkips: tryFailover's target probe rejects a
// candidate in maintenance and fails over to the next one.
func TestMultiDBMaintUnhealthyFailoverSkips(t *testing.T) {
	core := newMultidbCore(&MultiDBOptions{
		HealthCheckTimeout:        time.Second,
		FailoverStrategy:          WeightBasedFailoverStrategy{},
		ProbeTargetBeforeFailover: true,
		MaxFailoverAttempts:       3,
	})
	mkCB := func() *imultidb.CircuitBreaker {
		return imultidb.NewCircuitBreaker(imultidb.CircuitBreakerConfig{FailureThreshold: 1, SuccessThreshold: 1})
	}
	active := &multidbDatabase{id: 0, weight: 3, cb: mkCB(), policy: defaultMultiDBPolicy{}, checks: []MultiDBHealthCheck{okCheck}}
	maint, _ := newMaintTestDB(t, MultiDBMaintenanceUnhealthy, true)
	maint.id, maint.weight = 1, 2
	maint.checks = []MultiDBHealthCheck{okCheck}
	spare := &multidbDatabase{id: 2, weight: 1, cb: mkCB(), policy: defaultMultiDBPolicy{}, checks: []MultiDBHealthCheck{okCheck}}
	core.dbs[0], core.dbs[1], core.dbs[2] = active, maint, spare
	core.active.Store(0)
	active.cb.ForceOpen()

	if err := core.tryFailover(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if got := core.activeDatabaseID(); got != 2 {
		t.Fatalf("active=%d, want 2 (member in maintenance must be skipped)", got)
	}
}

func TestMultiDBMaintNoSCHNoWrap(t *testing.T) {
	var seen MultiDBHealthCheck
	db := &multidbDatabase{policy: &recordingPolicy{seen: &seen}}
	db.runPass(context.Background(), context.Background(), []MultiDBHealthCheck{okCheck})
	if _, wrapped := seen.(multidbMaintCheck); wrapped {
		t.Fatal("member without SCH got wrapped checks")
	}
}

type recordingPolicy struct{ seen *MultiDBHealthCheck }

func (p *recordingPolicy) Execute(_ context.Context, checks []MultiDBHealthCheck, _ *Client) bool {
	*p.seen = checks[0]
	return true
}

func (p *recordingPolicy) ExecuteCluster(_ context.Context, checks []MultiDBHealthCheck, _ *ClusterClient) bool {
	*p.seen = checks[0]
	return true
}
