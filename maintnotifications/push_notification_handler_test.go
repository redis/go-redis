package maintnotifications

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/interfaces"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/push"
)

// testOptions implements interfaces.OptionsInterface for testing SMIGRATED
type testOptions struct {
	nodeAddress string
}

func (to *testOptions) GetReadTimeout() time.Duration  { return 5 * time.Second }
func (to *testOptions) GetWriteTimeout() time.Duration { return 5 * time.Second }
func (to *testOptions) GetNetwork() string             { return "tcp" }
func (to *testOptions) GetAddr() string                { return "localhost:6379" }
func (to *testOptions) GetNodeAddress() string         { return to.nodeAddress }
func (to *testOptions) IsTLSEnabled() bool             { return false }
func (to *testOptions) GetProtocol() int               { return 3 }
func (to *testOptions) GetPoolSize() int               { return 10 }
func (to *testOptions) NewDialer() func(context.Context) (net.Conn, error) {
	return func(ctx context.Context) (net.Conn, error) { return nil, nil }
}

func createTestManager(nodeAddress string) *Manager {
	config := DefaultConfig()
	var opts interfaces.OptionsInterface
	if nodeAddress != "" {
		opts = &testOptions{nodeAddress: nodeAddress}
	}
	return &Manager{
		config:  config,
		options: opts,
	}
}

// TestHandleSMigrated_CorrectFormat tests that handleSMigrated correctly parses the nested array format
func TestHandleSMigrated_CorrectFormat(t *testing.T) {
	// Create a manager with matching original endpoint
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Create notification in the correct nested array format:
	// ["SMIGRATED", SeqID, [[source, target, slots], [source, target, slots], ...]]
	notification := []interface{}{
		"SMIGRATED",
		int64(12346),
		[]interface{}{
			[]interface{}{"127.0.0.1:6379", "127.0.0.1:6380", "123,456,789-1000"},
			[]interface{}{"127.0.0.1:6379", "127.0.0.1:6381", "124,457,300-500"},
		},
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil, // No connection needed for this test
	}

	// This should not return an error
	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err != nil {
		t.Errorf("handleSMigrated failed with correct format: %v", err)
	}
}

// TestHandleSMigrated_SingleTriplet tests parsing with a single triplet
func TestHandleSMigrated_SingleTriplet(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Single triplet in nested array format
	notification := []interface{}{
		"SMIGRATED",
		int64(100),
		[]interface{}{
			[]interface{}{"127.0.0.1:6379", "127.0.0.1:6380", "1000,2000-3000"},
		},
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err != nil {
		t.Errorf("handleSMigrated failed with single triplet: %v", err)
	}
}

// TestHandleSMigrated_NoMatchingSource tests that notification is ignored when source doesn't match
func TestHandleSMigrated_NoMatchingSource(t *testing.T) {
	// Create a manager with a different original endpoint
	manager := createTestManager("127.0.0.1:9999")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Notification with source that doesn't match our endpoint
	notification := []interface{}{
		"SMIGRATED",
		int64(200),
		[]interface{}{
			[]interface{}{"127.0.0.1:6379", "127.0.0.1:6380", "1000,2000-3000"},
		},
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	// Should not return an error, just silently ignore
	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err != nil {
		t.Errorf("handleSMigrated should not error when source doesn't match: %v", err)
	}
}

// TestHandleSMigrated_IncompleteTriplet tests that incomplete triplets are skipped
func TestHandleSMigrated_IncompleteTriplet(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Triplet with only 2 elements (missing slots) - should be skipped
	notification := []interface{}{
		"SMIGRATED",
		int64(300),
		[]interface{}{
			[]interface{}{"127.0.0.1:6379", "127.0.0.1:6380"}, // Missing slots
		},
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	// Should not error, just skip the malformed triplet
	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err != nil {
		t.Errorf("handleSMigrated should not error with incomplete triplet (just skip it): %v", err)
	}
}

// TestHandleSMigrated_TooFewElements tests that notifications with too few elements are rejected
func TestHandleSMigrated_TooFewElements(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Only SMIGRATED and SeqID, no triplets array
	notification := []interface{}{
		"SMIGRATED",
		int64(400),
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err == nil {
		t.Error("handleSMigrated should error with too few elements")
	}
}

// TestHandleSMigrated_EmptyTripletsArray tests that empty triplets array is rejected
func TestHandleSMigrated_EmptyTripletsArray(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Empty triplets array
	notification := []interface{}{
		"SMIGRATED",
		int64(500),
		[]interface{}{},
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err == nil {
		t.Error("handleSMigrated should error with empty triplets array")
	}
}

// TestHandleSMigrated_InvalidTripletsType tests that non-array triplets is rejected
func TestHandleSMigrated_InvalidTripletsType(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")

	handler := &NotificationHandler{
		manager: manager,
	}

	// Triplets is a string instead of array
	notification := []interface{}{
		"SMIGRATED",
		int64(600),
		"not an array",
	}

	ctx := context.Background()
	handlerCtx := push.NotificationHandlerContext{
		Conn: nil,
	}

	err := handler.handleSMigrated(ctx, handlerCtx, notification)
	if err == nil {
		t.Error("handleSMigrated should error with invalid triplets type")
	}
}

func TestHandleMoving_NullEndpointLeavesPubSubMarkedNotQueued(t *testing.T) {
	// Regression for #4245: a null-endpoint MOVING used to schedule the handoff
	// worker for PubSub connections (always IDLE). The worker re-inits the
	// socket without SUBSCRIBE, MarkHandoffQueued clears ShouldHandoff, and
	// messages stop arriving while Ping keeps succeeding.
	t.Run("timeS=0", func(t *testing.T) {
		cn, manager, hook := setupNullMovingPubSub(t, 0)
		// Allow the zero-delay AfterFunc to run.
		time.Sleep(50 * time.Millisecond)
		assertPubSubMarkedNotQueued(t, cn, manager, hook)
	})
	t.Run("timeS=2 keeps the timeS/2 delay", func(t *testing.T) {
		cn, manager, hook := setupNullMovingPubSub(t, 2)
		// A null endpoint means "reconnect to the same address after timeS/2":
		// PubSub must not be marked (and so must not reconnect) before then.
		time.Sleep(300 * time.Millisecond)
		if cn.ShouldHandoff() {
			t.Fatal("PubSub conn marked before timeS/2")
		}
		deadline := time.Now().Add(3 * time.Second)
		for !cn.ShouldHandoff() && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		assertPubSubMarkedNotQueued(t, cn, manager, hook)
	})
	t.Run("timeS=1 keeps the timeS/2 delay", func(t *testing.T) {
		cn, manager, hook := setupNullMovingPubSub(t, 1)
		time.Sleep(200 * time.Millisecond)
		if cn.ShouldHandoff() {
			t.Fatal("PubSub conn marked before timeS/2")
		}
		deadline := time.Now().Add(3 * time.Second)
		for !cn.ShouldHandoff() && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		assertPubSubMarkedNotQueued(t, cn, manager, hook)
	})
}

func setupNullMovingPubSub(t *testing.T, timeS int64) (*pool.Conn, *Manager, *PoolHook) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { server.Close(); client.Close() })

	psp := pool.NewPubSubPool(&pool.Options{Name: "pubsub-test"}, func(ctx context.Context, network, addr string) (net.Conn, error) {
		return client, nil
	})
	cn, err := psp.NewConn(context.Background(), "tcp", "localhost:6379", nil)
	if err != nil {
		t.Fatalf("PubSub NewConn: %v", err)
	}
	t.Cleanup(func() { cn.Close() })
	if !cn.IsPubSub() {
		t.Fatal("expected IsPubSub")
	}
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)

	manager := createTestManager("127.0.0.1:6379")
	hook := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		t.Error("handoff worker must not dial for PubSub null-endpoint MOVING")
		return nil, nil
	}, "tcp", DefaultConfig(), manager)
	manager.poolHooksRef = hook

	handler := &NotificationHandler{
		manager:           manager,
		operationsManager: manager,
	}

	notification := []interface{}{
		"MOVING",
		int64(42),
		timeS,
		nil, // null endpoint
	}
	if err := handler.handleMoving(context.Background(), push.NotificationHandlerContext{Conn: cn}, notification); err != nil {
		t.Fatalf("handleMoving: %v", err)
	}
	return cn, manager, hook
}

func assertPubSubMarkedNotQueued(t *testing.T, cn *pool.Conn, manager *Manager, hook *PoolHook) {
	t.Helper()
	if !cn.ShouldHandoff() {
		t.Fatal("expected ShouldHandoff so PubSub can reconnect and resubscribe")
	}
	if got := cn.GetHandoffEndpoint(); got != manager.options.GetAddr() {
		t.Fatalf("handoff endpoint=%q, want %q", got, manager.options.GetAddr())
	}
	if state := cn.GetStateMachine().GetState(); state != pool.StateIdle {
		t.Fatalf("state=%v, want Idle (worker must not ClaimIdleForHandoff)", state)
	}
	if hook.IsHandoffPending(cn) {
		t.Fatal("PubSub null-endpoint MOVING must not queue the handoff worker")
	}
}

// TestHandleMoving_NullEndpointTimerStoppedOnManagerClose verifies that the
// delayed handoff armed by a MOVING notification without a new endpoint does
// not run after Manager.Close has returned, as the handoff worker's retry
// timers are stopped by Shutdown.
func TestHandleMoving_NullEndpointTimerStoppedOnManagerClose(t *testing.T) {
	cn, manager, _ := setupNullMovingPubSub(t, 1)
	manager.shutdownTimeout = time.Second

	if err := manager.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The timer would fire at timeS/2 = 500ms and mark the connection.
	time.Sleep(800 * time.Millisecond)

	if cn.ShouldHandoff() {
		t.Fatal("connection was marked for handoff after Manager.Close returned")
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after Close: got %d, want 0", got)
	}
}

// TestRelaxingNotificationsRecordRelaxedTimeoutMetric tests that every
// notification that relaxes the connection timeout records the metric.
func TestRelaxingNotificationsRecordRelaxedTimeoutMetric(t *testing.T) {
	var recorded []string
	pool.SetAllMetricCallbacks(&pool.MetricCallbacks{
		ConnectionRelaxedTimeout: func(_ context.Context, delta int, _ *pool.Conn, _, notificationType string) {
			if delta == 1 {
				recorded = append(recorded, notificationType)
			}
		},
	})
	defer pool.SetAllMetricCallbacks(nil)

	handler := &NotificationHandler{manager: createTestManager("127.0.0.1:6379")}

	notifications := [][]interface{}{
		{"MIGRATING", int64(1), int64(5)},
		{"FAILING_OVER", int64(2), int64(5)},
		{"SMIGRATING", int64(3), "1000-2000"},
	}
	for _, notification := range notifications {
		name := notification[0].(string)
		recorded = nil
		conn := pool.NewConn(&mockNetConn{addr: "test:6379"})
		handlerCtx := push.NotificationHandlerContext{Conn: conn}

		if err := handler.HandlePushNotification(context.Background(), handlerCtx, notification); err != nil {
			t.Fatalf("%s: unexpected error: %v", name, err)
		}
		if !conn.HasRelaxedTimeout() {
			t.Fatalf("%s: expected relaxed timeout to be applied", name)
		}
		if len(recorded) != 1 || recorded[0] != name {
			t.Errorf("%s: expected one relaxed timeout metric for %q, got %v", name, name, recorded)
		}
	}
}

func TestHandleMoving_PubSubDoesNotLeakTrackedMovingOperation(t *testing.T) {
	t.Run("explicit endpoint", func(t *testing.T) {
		server, client := net.Pipe()
		t.Cleanup(func() { server.Close(); client.Close() })

		psp := pool.NewPubSubPool(&pool.Options{Name: "pubsub-test"}, func(ctx context.Context, network, addr string) (net.Conn, error) {
			return client, nil
		})
		cn, err := psp.NewConn(context.Background(), "tcp", "localhost:6379", nil)
		if err != nil {
			t.Fatalf("PubSub NewConn: %v", err)
		}
		t.Cleanup(func() { cn.Close() })

		manager := createTestManager("127.0.0.1:6379")
		handler := &NotificationHandler{
			manager:           manager,
			operationsManager: manager,
		}

		notification := []interface{}{"MOVING", int64(42), int64(15), "new-endpoint:6380"}
		if err := handler.handleMoving(context.Background(), push.NotificationHandlerContext{Conn: cn}, notification); err != nil {
			t.Fatalf("handleMoving: %v", err)
		}
		if !cn.ShouldHandoff() {
			t.Fatal("expected ShouldHandoff on PubSub connection")
		}
		if got := manager.GetActiveOperationCount(); got != 0 {
			t.Fatalf("active operations after PubSub MOVING: got %d, want 0", got)
		}
		if manager.IsHandoffInProgress() {
			t.Fatal("IsHandoffInProgress is true after PubSub MOVING")
		}
		if ops := manager.GetActiveMovingOperations(); len(ops) != 0 {
			t.Fatalf("active moving ops after PubSub MOVING: got %d, want 0", len(ops))
		}
	})

	t.Run("null endpoint", func(t *testing.T) {
		cn, manager, hook := setupNullMovingPubSub(t, 0)
		deadline := time.Now().Add(2 * time.Second)
		for !cn.ShouldHandoff() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		// Give the time.AfterFunc callback a chance to finish markConnForHandoff
		// after MarkForHandoff flips ShouldHandoff.
		time.Sleep(20 * time.Millisecond)
		assertPubSubMarkedNotQueued(t, cn, manager, hook)
		if got := manager.GetActiveOperationCount(); got != 0 {
			t.Fatalf("active operations after PubSub null-endpoint MOVING: got %d, want 0", got)
		}
		if ops := manager.GetActiveMovingOperations(); len(ops) != 0 {
			t.Fatalf("active moving ops after PubSub null-endpoint MOVING: got %d, want 0", len(ops))
		}
	})
}

func TestHandleMoving_NullEndpointQueueFailureUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	hook := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}, "tcp", DefaultConfig(), manager)
	manager.poolHooksRef = hook

	// Shut down the worker manager before the MOVING notification arrives so
	// queueHandoff fails in the idle null-endpoint callback.
	if err := hook.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Create a pooled connection in StateIdle so handleMoving enters the
	// null-endpoint idle-claim path (which requires IsPooled() && StateIdle).
	cp := pool.NewConnPool(&pool.Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &mockNetConn{addr: "127.0.0.1:6379"}, nil
		},
		PoolSize:           2,
		PoolTimeout:        time.Second,
		MaxConcurrentDials: 2,
	})
	t.Cleanup(func() { cp.Close() })
	conn, err := cp.Get(context.Background())
	if err != nil {
		t.Fatalf("cp.Get: %v", err)
	}
	conn.SetUsable(true)
	conn.SetUsed(true)
	cp.Put(context.Background(), conn)
	if !conn.IsPooled() || conn.GetStateMachine().GetState() != pool.StateIdle {
		t.Fatalf("expected pooled idle conn, got IsPooled=%v state=%v", conn.IsPooled(), conn.GetStateMachine().GetState())
	}

	handler := &NotificationHandler{
		manager:           manager,
		operationsManager: manager,
	}
	notification := []interface{}{"MOVING", int64(99), int64(0), nil}
	if err := handler.handleMoving(context.Background(), push.NotificationHandlerContext{Conn: conn}, notification); err != nil {
		t.Fatalf("handleMoving: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if conn.GetStateMachine().GetState() == pool.StateUnusable && manager.GetActiveOperationCount() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if state := conn.GetStateMachine().GetState(); state != pool.StateUnusable {
		t.Fatalf("expected idle conn to be claimed into StateUnusable, got %v", state)
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after null-endpoint queue failure: got %d, want 0", got)
	}
	if manager.IsHandoffInProgress() {
		t.Fatal("IsHandoffInProgress is true after null-endpoint queue failure")
	}
}
