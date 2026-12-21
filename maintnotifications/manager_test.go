package maintnotifications

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/interfaces"
	"github.com/redis/go-redis/v9/internal/pool"
)

// MockClient implements interfaces.ClientInterface for testing
type MockClient struct {
	options interfaces.OptionsInterface
}

func (mc *MockClient) GetOptions() interfaces.OptionsInterface {
	return mc.options
}

func (mc *MockClient) GetPushProcessor() interfaces.NotificationProcessor {
	return &MockPushProcessor{}
}

// MockPushProcessor implements interfaces.NotificationProcessor for testing
type MockPushProcessor struct{}

func (mpp *MockPushProcessor) RegisterHandler(notificationType string, handler interface{}, protected bool) error {
	return nil
}

func (mpp *MockPushProcessor) UnregisterHandler(pushNotificationName string) error {
	return nil
}

func (mpp *MockPushProcessor) GetHandler(pushNotificationName string) interface{} {
	return nil
}

// MockOptions implements interfaces.OptionsInterface for testing
type MockOptions struct{}

func (mo *MockOptions) GetReadTimeout() time.Duration {
	return 5 * time.Second
}

func (mo *MockOptions) GetWriteTimeout() time.Duration {
	return 5 * time.Second
}

func (mo *MockOptions) GetAddr() string {
	return "localhost:6379"
}

func (mo *MockOptions) GetNodeAddress() string {
	return "localhost:6379"
}

func (mo *MockOptions) IsTLSEnabled() bool {
	return false
}

func (mo *MockOptions) GetProtocol() int {
	return 3 // RESP3
}

func (mo *MockOptions) GetPoolSize() int {
	return 10
}

func (mo *MockOptions) GetNetwork() string {
	return "tcp"
}

func (mo *MockOptions) NewDialer() func(context.Context) (net.Conn, error) {
	return func(ctx context.Context) (net.Conn, error) {
		return nil, nil
	}
}

type mockRetirePool struct {
	pool.Pooler

	retiredConns     []*pool.Conn
	retireReason     string
	removeHookCalled bool
	retireBeforeHook bool
}

func (p *mockRetirePool) AddPoolHook(pool.PoolHook) {}
func (p *mockRetirePool) RemovePoolHook(pool.PoolHook) {
	p.removeHookCalled = true
}
func (p *mockRetirePool) RetireConns(_ context.Context, conns []*pool.Conn, reason string) {
	p.retiredConns = append(p.retiredConns, conns...)
	p.retireReason = reason
	p.retireBeforeHook = !p.removeHookCalled
}

func TestManagerMaintNotificationsConnCleanup(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	mockPool := &mockRetirePool{}
	manager, err := NewManager(client, mockPool, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	manager.InitPoolHook(func(context.Context, string, string) (net.Conn, error) { return nil, nil })

	conn := createMockPoolConnection()
	manager.TrackMaintNotificationsConn(conn)

	if err := manager.Close(); err != nil {
		t.Fatalf("manager close failed: %v", err)
	}
	if len(mockPool.retiredConns) != 1 || mockPool.retiredConns[0] != conn {
		t.Fatalf("expected tracked connection to be retired, got %v", mockPool.retiredConns)
	}
	if mockPool.retireReason != pool.CloseReasonMaintNotificationsDisabled {
		t.Fatalf("expected retire reason %q, got %q", pool.CloseReasonMaintNotificationsDisabled, mockPool.retireReason)
	}
	if !mockPool.retireBeforeHook {
		t.Fatal("expected maintnotifications connections to be retired before removing the pool hook")
	}
	if !mockPool.removeHookCalled {
		t.Fatal("expected pool hook to be removed")
	}
}

func TestManagerOnRemoveUntracksMaintNotificationsConn(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	mockPool := &mockRetirePool{}
	manager, err := NewManager(client, mockPool, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	manager.InitPoolHook(func(context.Context, string, string) (net.Conn, error) { return nil, nil })

	conn := createMockPoolConnection()
	manager.TrackMaintNotificationsConn(conn)
	manager.poolHooksRef.OnRemove(context.Background(), conn, errors.New("removed"))

	if err := manager.Close(); err != nil {
		t.Fatalf("manager close failed: %v", err)
	}
	if len(mockPool.retiredConns) != 0 {
		t.Fatalf("expected removed connection not to be retired, got %v", mockPool.retiredConns)
	}
}

func TestManagerRefactoring(t *testing.T) {
	t.Run("AtomicStateTracking", func(t *testing.T) {
		config := DefaultConfig()
		client := &MockClient{options: &MockOptions{}}

		manager, err := NewManager(client, nil, config)
		if err != nil {
			t.Fatalf("Failed to create maintnotifications manager: %v", err)
		}
		defer manager.Close()

		// Test initial state
		if manager.IsHandoffInProgress() {
			t.Error("Expected no handoff in progress initially")
		}

		if manager.GetActiveOperationCount() != 0 {
			t.Errorf("Expected 0 active operations, got %d", manager.GetActiveOperationCount())
		}

		if manager.GetState() != StateIdle {
			t.Errorf("Expected StateIdle, got %v", manager.GetState())
		}

		// Add an operation
		ctx := context.Background()
		deadline := time.Now().Add(30 * time.Second)
		err = manager.TrackMovingOperationWithConnID(ctx, "new-endpoint:6379", deadline, 12345, 1)
		if err != nil {
			t.Fatalf("Failed to track operation: %v", err)
		}

		// Test state after adding operation
		if !manager.IsHandoffInProgress() {
			t.Error("Expected handoff in progress after adding operation")
		}

		if manager.GetActiveOperationCount() != 1 {
			t.Errorf("Expected 1 active operation, got %d", manager.GetActiveOperationCount())
		}

		if manager.GetState() != StateMoving {
			t.Errorf("Expected StateMoving, got %v", manager.GetState())
		}

		// Remove the operation
		manager.UntrackOperationWithConnID(12345, 1)

		// Test state after removing operation
		if manager.IsHandoffInProgress() {
			t.Error("Expected no handoff in progress after removing operation")
		}

		if manager.GetActiveOperationCount() != 0 {
			t.Errorf("Expected 0 active operations, got %d", manager.GetActiveOperationCount())
		}

		if manager.GetState() != StateIdle {
			t.Errorf("Expected StateIdle, got %v", manager.GetState())
		}
	})

	t.Run("SyncMapPerformance", func(t *testing.T) {
		config := DefaultConfig()
		client := &MockClient{options: &MockOptions{}}

		manager, err := NewManager(client, nil, config)
		if err != nil {
			t.Fatalf("Failed to create maintnotifications manager: %v", err)
		}
		defer manager.Close()

		ctx := context.Background()
		deadline := time.Now().Add(30 * time.Second)

		// Test concurrent operations
		const numOps = 100
		for i := 0; i < numOps; i++ {
			err := manager.TrackMovingOperationWithConnID(ctx, "endpoint:6379", deadline, int64(i), uint64(i))
			if err != nil {
				t.Fatalf("Failed to track operation %d: %v", i, err)
			}
		}

		if manager.GetActiveOperationCount() != numOps {
			t.Errorf("Expected %d active operations, got %d", numOps, manager.GetActiveOperationCount())
		}

		// Test GetActiveMovingOperations
		operations := manager.GetActiveMovingOperations()
		if len(operations) != numOps {
			t.Errorf("Expected %d operations in map, got %d", numOps, len(operations))
		}

		// Remove all operations
		for i := 0; i < numOps; i++ {
			manager.UntrackOperationWithConnID(int64(i), uint64(i))
		}

		if manager.GetActiveOperationCount() != 0 {
			t.Errorf("Expected 0 active operations after cleanup, got %d", manager.GetActiveOperationCount())
		}
	})

	t.Run("DuplicateOperationHandling", func(t *testing.T) {
		config := DefaultConfig()
		client := &MockClient{options: &MockOptions{}}

		manager, err := NewManager(client, nil, config)
		if err != nil {
			t.Fatalf("Failed to create maintnotifications manager: %v", err)
		}
		defer manager.Close()

		ctx := context.Background()
		deadline := time.Now().Add(30 * time.Second)

		// Add operation
		err = manager.TrackMovingOperationWithConnID(ctx, "endpoint:6379", deadline, 12345, 1)
		if err != nil {
			t.Fatalf("Failed to track operation: %v", err)
		}

		// Try to add duplicate operation
		err = manager.TrackMovingOperationWithConnID(ctx, "other:6379", deadline, 12345, 1)
		if err != nil {
			t.Fatalf("Duplicate operation should not return error: %v", err)
		}

		// Should still have only 1 operation
		if manager.GetActiveOperationCount() != 1 {
			t.Errorf("Expected 1 active operation after duplicate, got %d", manager.GetActiveOperationCount())
		}
		key := MovingOperationKey{SeqID: 12345, ConnID: 1}
		op := manager.GetActiveMovingOperations()[key]
		if op == nil || op.NewEndpoint != "endpoint:6379" {
			t.Fatalf("duplicate replaced original operation: %+v", op)
		}
		op.NewEndpoint = "edited"

		// The same sequence ID on a different connection is not a duplicate.
		if err := manager.TrackMovingOperationWithConnID(ctx, "other:6379", deadline, 12345, 2); err != nil {
			t.Fatal(err)
		}
		if n := manager.GetActiveOperationCount(); n != 2 {
			t.Fatalf("expected two active operations, got %d", n)
		}
		manager.UntrackOperationWithConnID(12345, 2)
		manager.UntrackOperationWithConnID(12345, 2)
		ops := manager.GetActiveMovingOperations()
		if len(ops) != 1 || ops[key] == nil || ops[key].NewEndpoint != "endpoint:6379" {
			t.Errorf("expected original operation after partial completion, got %+v", ops[key])
		}
		if n := manager.GetActiveOperationCount(); n != 1 || manager.GetState() != StateMoving || !manager.IsHandoffInProgress() {
			t.Errorf("expected one handoff still in progress, got count=%d state=%v", n, manager.GetState())
		}
	})

	t.Run("NotificationTypeConstants", func(t *testing.T) {
		// Test that constants are properly defined
		expectedTypes := []string{
			NotificationMoving,
			NotificationMigrating,
			NotificationMigrated,
			NotificationFailingOver,
			NotificationFailedOver,
			NotificationSMigrating,
			NotificationSMigrated,
		}

		if len(maintenanceNotificationTypes) != len(expectedTypes) {
			t.Errorf("Expected %d notification types, got %d", len(expectedTypes), len(maintenanceNotificationTypes))
		}

		// Test that all expected types are present
		typeMap := make(map[string]bool)
		for _, t := range maintenanceNotificationTypes {
			typeMap[t] = true
		}

		for _, expected := range expectedTypes {
			if !typeMap[expected] {
				t.Errorf("Expected notification type %s not found in maintenanceNotificationTypes", expected)
			}
		}

		// Test that maintenanceNotificationTypes contains all expected constants
		expectedConstants := []string{
			NotificationMoving,
			NotificationMigrating,
			NotificationMigrated,
			NotificationFailingOver,
			NotificationFailedOver,
		}

		for _, expected := range expectedConstants {
			found := false
			for _, actual := range maintenanceNotificationTypes {
				if actual == expected {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("Expected constant %s not found in maintenanceNotificationTypes", expected)
			}
		}
	})
}

func TestManagerMovingOperationsConcurrentWithClose(t *testing.T) {
	m := &Manager{}
	track := func(id uint64) error {
		return m.TrackMovingOperationWithConnID(t.Context(), "node:6379", time.Time{}, 1, id)
	}
	if err := track(101); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Go(func() {
		<-start
		for id := range uint64(100) {
			if err := track(id); err != nil && err != ErrShutdown {
				t.Error(err)
			}
		}
	})
	wg.Go(func() {
		<-start
		for id := range uint64(100) {
			m.UntrackOperationWithConnID(1, id)
			if n := m.GetActiveOperationCount(); n < 0 {
				t.Errorf("negative active count: %d", n)
			}
		}
	})
	wg.Go(func() {
		<-start
		m.GetActiveMovingOperations()
	})
	close(start)
	err := m.Close()
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}

	assertTrackingClosed(t, m)
}

func TestManagerCloseWhileIdle(t *testing.T) {
	closeIdle := func(t *testing.T, m *Manager) {
		t.Helper()
		if m.GetActiveOperationCount() != 0 || len(m.GetActiveMovingOperations()) != 0 {
			t.Fatal("expected no active handoffs before Close")
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		assertTrackingClosed(t, m)
	}

	t.Run("never tracked", func(t *testing.T) {
		closeIdle(t, &Manager{})
	})
	t.Run("last handoff completed", func(t *testing.T) {
		m := &Manager{}
		if err := m.TrackMovingOperationWithConnID(t.Context(), "node:6379", time.Time{}, 1, 1); err != nil {
			t.Fatal(err)
		}
		if m.GetActiveOperationCount() != 1 {
			t.Fatal("expected one active handoff")
		}
		m.UntrackOperationWithConnID(1, 1)
		closeIdle(t, m)
	})
}

func assertTrackingClosed(t *testing.T, m *Manager) {
	t.Helper()
	if err := m.TrackMovingOperationWithConnID(t.Context(), "node:6379", time.Time{}, 1, 100); err != ErrShutdown {
		t.Errorf("track after Close: got %v, want ErrShutdown", err)
	}
	if n, ops := m.GetActiveOperationCount(), len(m.GetActiveMovingOperations()); n != 0 || ops != 0 || m.GetState() != StateIdle || m.IsHandoffInProgress() {
		t.Errorf("expected idle manager after Close, got count=%d operations=%d state=%v handoff=%t", n, ops, m.GetState(), m.IsHandoffInProgress())
	}
}

type closeOnLog struct{ manager *Manager }

func (l closeOnLog) Printf(context.Context, string, ...interface{}) {
	_ = l.manager.Close()
}

func TestManagerCloseDuringMovingUpdate(t *testing.T) {
	// Close from the debug log to force shutdown between the map update
	// and the old counter update, without depending on goroutine timing.
	for _, action := range []string{"track", "untrack"} {
		t.Run(action, func(t *testing.T) {
			m := &Manager{}
			track := func(id uint64) {
				if err := m.TrackMovingOperationWithConnID(t.Context(), "node:6379", time.Time{}, 1, id); err != nil {
					t.Fatal(err)
				}
			}
			// Keep one other operation so a stale size would also be nonzero.
			track(1)
			if action == "untrack" {
				track(2)
			}
			defer internal.Logger.Store(internal.Logger.Load())
			defer internal.LogLevel.Store(internal.LogLevel.Load())
			internal.Logger.Store(closeOnLog{m})
			internal.LogLevel.Store(internal.LogLevelDebug)
			if action == "track" {
				track(2)
			} else {
				m.UntrackOperationWithConnID(1, 2)
			}
			if !m.closed.Load() {
				t.Fatal("expected Close during logging")
			}
			if n, ops := m.GetActiveOperationCount(), len(m.GetActiveMovingOperations()); n != 0 || ops != 0 || m.GetState() != StateIdle || m.IsHandoffInProgress() {
				t.Errorf("after Close: count=%d operations=%d state=%v handoff=%t", n, ops, m.GetState(), m.IsHandoffInProgress())
			}
		})
	}
}
