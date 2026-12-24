package maintnotifications

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// mockNetConn implements net.Conn for testing
type mockNetConn struct {
	addr           string
	shouldFailInit bool
}

func (m *mockNetConn) Read(b []byte) (n int, err error)   { return 0, nil }
func (m *mockNetConn) Write(b []byte) (n int, err error)  { return len(b), nil }
func (m *mockNetConn) Close() error                       { return nil }
func (m *mockNetConn) LocalAddr() net.Addr                { return &mockAddr{m.addr} }
func (m *mockNetConn) RemoteAddr() net.Addr               { return &mockAddr{m.addr} }
func (m *mockNetConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockNetConn) SetReadDeadline(t time.Time) error  { return nil }
func (m *mockNetConn) SetWriteDeadline(t time.Time) error { return nil }

type mockAddr struct {
	addr string
}

func (m *mockAddr) Network() string { return "tcp" }
func (m *mockAddr) String() string  { return m.addr }

// createMockPoolConnection creates a mock pool connection for testing
func createMockPoolConnection() *pool.Conn {
	mockNetConn := &mockNetConn{addr: "test:6379"}
	conn := pool.NewConn(mockNetConn)
	conn.SetUsable(true) // Make connection usable for testing (transitions to IDLE)
	// Simulate real flow: connection is acquired (IDLE → IN_USE) before OnPut is called
	conn.SetUsed(true) // Transition to IN_USE state
	return conn
}

// mockPool implements pool.Pooler for testing
type mockPool struct {
	removedConnections map[uint64]bool
	mu                 sync.Mutex
}

func (mp *mockPool) NewConn(ctx context.Context) (*pool.Conn, error) {
	return nil, errors.New("not implemented")
}

func (mp *mockPool) CloseConn(ctx context.Context, conn *pool.Conn, reason string, fromState string) error {
	return nil
}

func (mp *mockPool) Get(ctx context.Context) (*pool.Conn, error) {
	return nil, errors.New("not implemented")
}

func (mp *mockPool) Put(ctx context.Context, conn *pool.Conn) {
	// Not implemented for testing
}

func (mp *mockPool) Remove(ctx context.Context, conn *pool.Conn, reason error) {
	mp.mu.Lock()
	defer mp.mu.Unlock()

	// Use pool.Conn directly - no adapter needed
	mp.removedConnections[conn.GetID()] = true
}

func (mp *mockPool) RemoveWithoutTurn(ctx context.Context, conn *pool.Conn, reason error) {
	// For mock pool, same behavior as Remove since we don't have a turn-based queue
	mp.Remove(ctx, conn, reason)
}

// WasRemoved safely checks if a connection was removed from the pool
func (mp *mockPool) WasRemoved(connID uint64) bool {
	mp.mu.Lock()
	defer mp.mu.Unlock()
	return mp.removedConnections[connID]
}

func (mp *mockPool) Len() int {
	return 0
}

func (mp *mockPool) IdleLen() int {
	return 0
}

func (mp *mockPool) Stats() *pool.Stats {
	return &pool.Stats{}
}

func (mp *mockPool) Size() int {
	return 0
}

func (mp *mockPool) AddPoolHook(hook pool.PoolHook) {
	// Mock implementation - do nothing
}

func (mp *mockPool) RemovePoolHook(hook pool.PoolHook) {
	// Mock implementation - do nothing
}

func (mp *mockPool) Close() error {
	return nil
}

// TestConnectionHook tests the Redis connection processor functionality
func TestConnectionHook(t *testing.T) {
	// Create a base dialer for testing
	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}

	t.Run("SuccessfulEventDrivenHandoff", func(t *testing.T) {
		config := &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        1,  // Use only 1 worker to ensure synchronization
			HandoffQueueSize:  10, // Explicit queue size to avoid 0-size queue
			MaxHandoffRetries: 3,
		}
		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("new-endpoint:6379", 12345); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Verify connection is marked for handoff
		if !conn.ShouldHandoff() {
			t.Fatal("Connection should be marked for handoff")
		}
		// Set a mock initialization function with synchronization
		initConnCalled := make(chan bool, 1)
		proceedWithInit := make(chan bool, 1)
		initConnFunc := func(ctx context.Context, cn *pool.Conn) error {
			select {
			case initConnCalled <- true:
			default:
			}
			// Wait for test to proceed
			<-proceedWithInit
			return nil
		}
		conn.SetInitConnFunc(initConnFunc)

		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not error: %v", err)
		}

		// Should pool the connection immediately (handoff queued)
		if !shouldPool {
			t.Error("Connection should be pooled immediately with event-driven handoff")
		}
		if shouldRemove {
			t.Error("Connection should not be removed when queuing handoff")
		}

		// Wait for initialization to be called (indicates handoff started)
		select {
		case <-initConnCalled:
			// Good, initialization was called
		case <-time.After(5 * time.Second):
			t.Fatal("Timeout waiting for initialization function to be called")
		}

		// Connection should be in pending map while initialization is blocked
		if _, pending := processor.GetPendingMap().Load(conn.GetID()); !pending {
			t.Error("Connection should be in pending handoffs map")
		}

		// Allow initialization to proceed
		proceedWithInit <- true

		// Wait for handoff to complete with proper timeout and polling
		timeout := time.After(2 * time.Second)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		handoffCompleted := false
		for !handoffCompleted {
			select {
			case <-timeout:
				t.Fatal("Timeout waiting for handoff to complete")
			case <-ticker.C:
				if _, pending := processor.GetPendingMap().Load(conn); !pending {
					handoffCompleted = true
				}
			}
		}

		// Verify handoff completed (removed from pending map)
		if _, pending := processor.GetPendingMap().Load(conn); pending {
			t.Error("Connection should be removed from pending map after handoff")
		}

		// Verify connection is usable again
		if !conn.IsUsable() {
			t.Error("Connection should be usable after successful handoff")
		}

		// Verify handoff state is cleared
		if conn.ShouldHandoff() {
			t.Error("Connection should not be marked for handoff after completion")
		}
	})

	t.Run("HandoffNotNeeded", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		conn := createMockPoolConnection()
		// Don't mark for handoff

		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not error when handoff not needed: %v", err)
		}

		// Should pool the connection normally
		if !shouldPool {
			t.Error("Connection should be pooled when no handoff needed")
		}
		if shouldRemove {
			t.Error("Connection should not be removed when no handoff needed")
		}
	})
	t.Run("EmptyEndpoint", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("", 12345); err != nil { // Empty endpoint
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}
		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not error with empty endpoint: %v", err)
		}

		// Should pool the connection (empty endpoint clears state)
		if !shouldPool {
			t.Error("Connection should be pooled after clearing empty endpoint")
		}
		if shouldRemove {
			t.Error("Connection should not be removed after clearing empty endpoint")
		}

		// State should be cleared
		if conn.ShouldHandoff() {
			t.Error("Connection should not be marked for handoff after clearing empty endpoint")
		}
	})

	t.Run("EventDrivenHandoffDialerError", func(t *testing.T) {
		// Create a failing base dialer
		failingDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, errors.New("dial failed")
		}

		config := &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        2,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 2,                      // Reduced retries for faster test
			HandoffTimeout:    500 * time.Millisecond, // Shorter timeout for faster test
		}
		processor := NewPoolHook(failingDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("new-endpoint:6379", 12345); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not return error to caller: %v", err)
		}

		// Should pool the connection initially (handoff queued)
		if !shouldPool {
			t.Error("Connection should be pooled initially with event-driven handoff")
		}
		if shouldRemove {
			t.Error("Connection should not be removed when queuing handoff")
		}

		// Wait for handoff to complete and fail with proper timeout and polling
		timeout := time.After(3 * time.Second)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		// wait for handoff to start
		time.Sleep(50 * time.Millisecond)
		handoffCompleted := false
		for !handoffCompleted {
			select {
			case <-timeout:
				t.Fatal("Timeout waiting for failed handoff to complete")
			case <-ticker.C:
				if _, pending := processor.GetPendingMap().Load(conn.GetID()); !pending {
					handoffCompleted = true
				}
			}
		}

		// Connection should be removed from pending map after failed handoff
		if _, pending := processor.GetPendingMap().Load(conn.GetID()); pending {
			t.Error("Connection should be removed from pending map after failed handoff")
		}

		// Wait for retries to complete (with MaxHandoffRetries=2, it will retry twice then give up)
		// Each retry has a delay of handoffTimeout/2 = 250ms, so wait for all retries to complete
		time.Sleep(800 * time.Millisecond)

		// After max retries are reached, the connection should be removed from pool
		// and handoff state should be cleared
		if conn.ShouldHandoff() {
			t.Error("Connection should not be marked for handoff after max retries reached")
		}

		t.Logf("EventDrivenHandoffDialerError test completed successfully")
	})

	t.Run("BufferedDataRESP2", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		conn := createMockPoolConnection()

		// For this test, we'll just verify the logic works for connections without buffered data
		// The actual buffered data detection is handled by the pool's connection health check
		// which is outside the scope of the Redis connection processor

		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not error: %v", err)
		}

		// Should pool the connection normally (no buffered data in mock)
		if !shouldPool {
			t.Error("Connection should be pooled when no buffered data")
		}
		if shouldRemove {
			t.Error("Connection should not be removed when no buffered data")
		}
	})

	t.Run("OnGet", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		conn := createMockPoolConnection()

		ctx := context.Background()
		acceptCon, err := processor.OnGet(ctx, conn, false)
		if err != nil {
			t.Errorf("OnGet should not error for normal connection: %v", err)
		}
		if !acceptCon {
			t.Error("Connection should be accepted for normal connection")
		}
	})

	t.Run("OnGetWithPendingHandoff", func(t *testing.T) {
		config := &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        2,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3, // Explicit queue size to avoid 0-size queue
		}
		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		conn := createMockPoolConnection()

		// Simulate a pending handoff by marking for handoff and queuing
		conn.MarkForHandoff("new-endpoint:6379", 12345)
		processor.GetPendingMap().Store(conn.GetID(), int64(12345)) // Store connID -> seqID
		conn.MarkQueuedForHandoff()                                 // Mark as queued (sets ShouldHandoff=false, state=UNUSABLE)

		ctx := context.Background()
		acceptCon, err := processor.OnGet(ctx, conn, false)
		// After MarkQueuedForHandoff, ShouldHandoff() returns false, so we get ErrConnectionMarkedForHandoff
		// (from IsUsable() check) instead of ErrConnectionMarkedForHandoffWithState
		if err != ErrConnectionMarkedForHandoff {
			t.Errorf("Expected ErrConnectionMarkedForHandoff, got %v", err)
		}
		if acceptCon {
			t.Error("Connection should not be accepted when marked for handoff")
		}

		// Clean up
		processor.GetPendingMap().Delete(conn)
	})

	t.Run("EventDrivenStateManagement", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		defer processor.Shutdown(context.Background())

		conn := createMockPoolConnection()

		// Test initial state - no pending handoffs
		if _, pending := processor.GetPendingMap().Load(conn); pending {
			t.Error("New connection should not have pending handoffs")
		}

		// Test adding to pending map
		conn.MarkForHandoff("new-endpoint:6379", 12345)
		processor.GetPendingMap().Store(conn.GetID(), int64(12345)) // Store connID -> seqID
		conn.MarkQueuedForHandoff()                                 // Mark as queued (sets ShouldHandoff=false, state=UNUSABLE)

		if _, pending := processor.GetPendingMap().Load(conn.GetID()); !pending {
			t.Error("Connection should be in pending map")
		}

		// Test OnGet with pending handoff
		ctx := context.Background()
		acceptCon, err := processor.OnGet(ctx, conn, false)
		// After MarkQueuedForHandoff, ShouldHandoff() returns false, so we get ErrConnectionMarkedForHandoff
		if err != ErrConnectionMarkedForHandoff {
			t.Errorf("Should return ErrConnectionMarkedForHandoff for pending connection, got %v", err)
		}
		if acceptCon {
			t.Error("Should not accept connection with pending handoff")
		}

		// Test removing from pending map and clearing handoff state
		processor.GetPendingMap().Delete(conn)
		if _, pending := processor.GetPendingMap().Load(conn); pending {
			t.Error("Connection should be removed from pending map")
		}

		// Clear handoff state to simulate completed handoff
		conn.ClearHandoffState()
		conn.SetUsable(true) // Make connection usable again

		// Test OnGet without pending handoff
		acceptCon, err = processor.OnGet(ctx, conn, false)
		if err != nil {
			t.Errorf("Should not return error for non-pending connection: %v", err)
		}
		if !acceptCon {
			t.Error("Should accept connection without pending handoff")
		}
	})

	t.Run("EventDrivenQueueOptimization", func(t *testing.T) {
		// Create processor with small queue to test optimization features
		config := &Config{
			MaxWorkers:        3,
			HandoffQueueSize:  2,
			MaxHandoffRetries: 3, // Small queue to trigger optimizations
		}

		baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
			// Add small delay to simulate network latency
			time.Sleep(10 * time.Millisecond)
			return &mockNetConn{addr: addr}, nil
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		// Create multiple connections that need handoff to fill the queue
		connections := make([]*pool.Conn, 5)
		for i := 0; i < 5; i++ {
			connections[i] = createMockPoolConnection()
			if err := connections[i].MarkForHandoff("new-endpoint:6379", int64(i)); err != nil {
				t.Fatalf("Failed to mark conn[%d] for handoff: %v", i, err)
			}
			// Set a mock initialization function
			connections[i].SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
				return nil
			})
		}

		ctx := context.Background()
		successCount := 0

		// Process connections - should trigger scaling and timeout logic
		for _, conn := range connections {
			shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
			if err != nil {
				t.Logf("OnPut returned error (expected with timeout): %v", err)
			}

			if shouldPool && !shouldRemove {
				successCount++
			}
		}

		// With timeout and scaling, most handoffs should eventually succeed
		if successCount == 0 {
			t.Error("Should have queued some handoffs with timeout and scaling")
		}

		t.Logf("Successfully queued %d handoffs with optimization features", successCount)

		// Give time for workers to process and scaling to occur
		time.Sleep(100 * time.Millisecond)
	})

	t.Run("WorkerScalingBehavior", func(t *testing.T) {
		// Create processor with small queue to test scaling behavior
		config := &Config{
			MaxWorkers:        15, // Set to >= 10 to test explicit value preservation
			HandoffQueueSize:  1,
			MaxHandoffRetries: 3, // Very small queue to force scaling
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		// Verify initial worker count (should be 0 with on-demand workers)
		if processor.GetCurrentWorkers() != 0 {
			t.Errorf("Expected 0 initial workers with on-demand system, got %d", processor.GetCurrentWorkers())
		}
		if processor.GetMaxWorkers() != 15 {
			t.Errorf("Expected maxWorkers=15, got %d", processor.GetMaxWorkers())
		}

		// The on-demand worker behavior creates workers only when needed
		// This test just verifies the basic configuration is correct
		t.Logf("On-demand worker configuration verified - Max: %d, Current: %d",
			processor.GetMaxWorkers(), processor.GetCurrentWorkers())
	})

	t.Run("PassiveTimeoutRestoration", func(t *testing.T) {
		// Create processor with fast post-handoff duration for testing
		config := &Config{
			MaxWorkers:                 2,
			HandoffQueueSize:           10,
			MaxHandoffRetries:          3,                      // Allow retries for successful handoff
			PostHandoffRelaxedDuration: 100 * time.Millisecond, // Fast expiration for testing
			RelaxedTimeout:             5 * time.Second,
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		ctx := context.Background()

		// Create a connection and trigger handoff
		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Set a mock initialization function
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			return nil
		})

		// Process the connection to trigger handoff
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("Handoff should succeed: %v", err)
		}
		if !shouldPool || shouldRemove {
			t.Error("Connection should be pooled after handoff")
		}

		// Wait for handoff to complete with proper timeout and polling
		timeout := time.After(1 * time.Second)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()

		handoffCompleted := false
		for !handoffCompleted {
			select {
			case <-timeout:
				t.Fatal("Timeout waiting for handoff to complete")
			case <-ticker.C:
				if _, pending := processor.GetPendingMap().Load(conn); !pending {
					handoffCompleted = true
				}
			}
		}

		// Verify relaxed timeout is set with deadline
		if !conn.HasRelaxedTimeout() {
			t.Error("Connection should have relaxed timeout after handoff")
		}

		// Test that timeout is still active before deadline
		// We'll use HasRelaxedTimeout which internally checks the deadline
		if !conn.HasRelaxedTimeout() {
			t.Error("Connection should still have active relaxed timeout before deadline")
		}

		// Wait for deadline to pass
		time.Sleep(150 * time.Millisecond) // 100ms deadline + buffer

		// Test that timeout is automatically restored after deadline
		// HasRelaxedTimeout should return false after deadline passes
		if conn.HasRelaxedTimeout() {
			t.Error("Connection should not have active relaxed timeout after deadline")
		}

		// Additional verification: calling HasRelaxedTimeout again should still return false
		// and should have cleared the internal timeout values
		if conn.HasRelaxedTimeout() {
			t.Error("Connection should not have relaxed timeout after deadline (second check)")
		}

		t.Logf("Passive timeout restoration test completed successfully")
	})

	t.Run("UsableFlagBehavior", func(t *testing.T) {
		config := &Config{
			MaxWorkers:        2,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		ctx := context.Background()

		// Create a new connection
		mockNetConn := &mockNetConn{addr: "test:6379"}
		conn := pool.NewConn(mockNetConn)

		// New connections in CREATED state are usable (they pass OnGet() before initialization)
		// The initialization happens AFTER OnGet() in the client code
		if !conn.IsUsable() {
			t.Error("New connection should be usable (CREATED state is usable)")
		}

		// Simulate initialization by transitioning to IDLE
		conn.GetStateMachine().Transition(pool.StateIdle)
		if !conn.IsUsable() {
			t.Error("Connection should be usable after initialization (IDLE state)")
		}

		// OnGet should succeed for usable connection
		acceptConn, err := processor.OnGet(ctx, conn, false)
		if err != nil {
			t.Errorf("OnGet should succeed for usable connection: %v", err)
		}

		if !acceptConn {
			t.Error("Connection should be accepted when usable")
		}

		// Mark connection for handoff
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Set a mock initialization function
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			return nil
		})

		// Connection should still be usable until queued, but marked for handoff
		if !conn.IsUsable() {
			t.Error("Connection should still be usable after being marked for handoff (until queued)")
		}
		if !conn.ShouldHandoff() {
			t.Error("Connection should be marked for handoff")
		}

		// OnGet should FAIL for connection marked for handoff
		// Even though the connection is still in a usable state, the metadata indicates
		// it should be handed off, so we reject it to prevent using a connection that
		// will be moved to a different endpoint
		acceptConn, err = processor.OnGet(ctx, conn, false)
		if err == nil {
			t.Error("OnGet should fail for connection marked for handoff")
		}
		if err != ErrConnectionMarkedForHandoffWithState {
			t.Errorf("Expected ErrConnectionMarkedForHandoffWithState, got %v", err)
		}
		if acceptConn {
			t.Error("Connection should not be accepted when marked for handoff")
		}

		// Process the connection to trigger handoff
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should succeed: %v", err)
		}
		if !shouldPool || shouldRemove {
			t.Errorf("Connection should be pooled after handoff (shouldPool=%v, shouldRemove=%v)", shouldPool, shouldRemove)
		}

		// Wait for handoff to complete with polling instead of fixed sleep
		// This avoids flakiness on slow CI runners where 50ms may not be enough
		maxWait := 500 * time.Millisecond
		pollInterval := 10 * time.Millisecond
		deadline := time.Now().Add(maxWait)

		handoffCompleted := false
		for time.Now().Before(deadline) {
			if conn.IsUsable() && !processor.IsHandoffPending(conn) {
				handoffCompleted = true
				break
			}
			time.Sleep(pollInterval)
		}

		if !handoffCompleted {
			t.Fatalf("Handoff did not complete within %v (IsUsable=%v, IsHandoffPending=%v)",
				maxWait, conn.IsUsable(), processor.IsHandoffPending(conn))
		}
		// After handoff completion, connection should be usable again
		if !conn.IsUsable() {
			t.Error("Connection should be usable after handoff completion")
		}

		// OnGet should succeed again
		acceptConn, err = processor.OnGet(ctx, conn, false)
		if err != nil {
			t.Errorf("OnGet should succeed after handoff completion: %v", err)
		}

		if !acceptConn {
			t.Error("Connection should be accepted after handoff completion")
		}

		t.Logf("Usable flag behavior test completed successfully")
	})

	t.Run("StaticQueueBehavior", func(t *testing.T) {
		config := &Config{
			MaxWorkers:        3,
			HandoffQueueSize:  50,
			MaxHandoffRetries: 3, // Explicit static queue size
		}

		processor := NewPoolHookWithPoolSize(baseDialer, "tcp", config, nil, 100) // Pool size: 100
		defer processor.Shutdown(context.Background())

		// Verify queue capacity matches configured size
		queueCapacity := cap(processor.GetHandoffQueue())
		if queueCapacity != 50 {
			t.Errorf("Expected queue capacity 50, got %d", queueCapacity)
		}

		// Test that queue size is static regardless of pool size
		// (No dynamic resizing should occur)

		ctx := context.Background()

		// Fill part of the queue
		for i := 0; i < 10; i++ {
			conn := createMockPoolConnection()
			if err := conn.MarkForHandoff("new-endpoint:6379", int64(i+1)); err != nil {
				t.Fatalf("Failed to mark conn[%d] for handoff: %v", i, err)
			}
			// Set a mock initialization function
			conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
				return nil
			})

			shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
			if err != nil {
				t.Errorf("Failed to queue handoff %d: %v", i, err)
			}

			if !shouldPool || shouldRemove {
				t.Errorf("conn[%d] should be pooled after handoff (shouldPool=%v, shouldRemove=%v)",
					i, shouldPool, shouldRemove)
			}
		}

		// Verify queue capacity remains static (the main purpose of this test)
		finalCapacity := cap(processor.GetHandoffQueue())

		if finalCapacity != 50 {
			t.Errorf("Queue capacity should remain static at 50, got %d", finalCapacity)
		}

		// Note: We don't check queue size here because workers process items quickly
		// The important thing is that the capacity remains static regardless of pool size
	})

	t.Run("ConnectionRemovalOnHandoffFailure", func(t *testing.T) {
		// Create a failing dialer that will cause handoff initialization to fail
		failingDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
			// Return a connection that will fail during initialization
			return &mockNetConn{addr: addr, shouldFailInit: true}, nil
		}

		config := &Config{
			MaxWorkers:        2,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}

		processor := NewPoolHook(failingDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		// Create a mock pool that tracks removals
		mockPool := &mockPool{removedConnections: make(map[uint64]bool)}
		processor.SetPool(mockPool)

		ctx := context.Background()

		// Create a connection and mark it for handoff
		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Set a failing initialization function
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			return fmt.Errorf("initialization failed")
		})

		// Process the connection - handoff should fail and connection should be removed
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Errorf("OnPut should not error: %v", err)
		}
		if !shouldPool || shouldRemove {
			t.Error("Connection should be pooled after failed handoff attempt")
		}

		// Wait for the handoff to be attempted, retried (MaxHandoffRetries:3
		// with backoff), and finally fail: a fixed sleep loses that race on
		// loaded runners, so poll until the removal lands.
		deadline := time.Now().Add(5 * time.Second)
		for !mockPool.WasRemoved(conn.GetID()) && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !mockPool.WasRemoved(conn.GetID()) {
			t.Errorf("conn[%d] should have been removed from pool after handoff failure", conn.GetID())
		}

		t.Logf("Connection removal on handoff failure test completed successfully")
	})

	t.Run("PostHandoffRelaxedTimeout", func(t *testing.T) {
		// Create config with short post-handoff duration for testing
		config := &Config{
			MaxWorkers:                 2,
			HandoffQueueSize:           10,
			MaxHandoffRetries:          3, // Allow retries for successful handoff
			RelaxedTimeout:             5 * time.Second,
			PostHandoffRelaxedDuration: 100 * time.Millisecond, // Short for testing
		}

		baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
			return &mockNetConn{addr: addr}, nil
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("new-endpoint:6379", 12345); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Set a mock initialization function
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			return nil
		})

		ctx := context.Background()
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Fatalf("OnPut failed: %v", err)
		}

		if !shouldPool {
			t.Error("Connection should be pooled after successful handoff")
		}

		if shouldRemove {
			t.Error("Connection should not be removed after successful handoff")
		}

		// Wait for the handoff to complete (it happens asynchronously)
		timeout := time.After(1 * time.Second)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()

		handoffCompleted := false
		for !handoffCompleted {
			select {
			case <-timeout:
				t.Fatal("Timeout waiting for handoff to complete")
			case <-ticker.C:
				if _, pending := processor.GetPendingMap().Load(conn); !pending {
					handoffCompleted = true
				}
			}
		}

		// Verify that relaxed timeout was applied to the new connection
		if !conn.HasRelaxedTimeout() {
			t.Error("New connection should have relaxed timeout applied after handoff")
		}

		// Wait for the post-handoff duration to expire
		time.Sleep(150 * time.Millisecond) // Slightly longer than PostHandoffRelaxedDuration

		// Verify that relaxed timeout was automatically cleared
		if conn.HasRelaxedTimeout() {
			t.Error("Relaxed timeout should be automatically cleared after post-handoff duration")
		}
	})

	t.Run("MarkForHandoff returns error when already marked", func(t *testing.T) {
		conn := createMockPoolConnection()

		// First mark should succeed
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("First MarkForHandoff should succeed: %v", err)
		}

		// Second mark should fail
		if err := conn.MarkForHandoff("another-endpoint:6379", 2); err == nil {
			t.Fatal("Second MarkForHandoff should return error")
		} else if err.Error() != "connection is already marked for handoff" {
			t.Fatalf("Expected specific error message, got: %v", err)
		}

		// Verify original handoff data is preserved
		if !conn.ShouldHandoff() {
			t.Fatal("Connection should still be marked for handoff")
		}
		if conn.GetHandoffEndpoint() != "new-endpoint:6379" {
			t.Fatalf("Expected original endpoint, got: %s", conn.GetHandoffEndpoint())
		}
		if conn.GetMovingSeqID() != 1 {
			t.Fatalf("Expected original sequence ID, got: %d", conn.GetMovingSeqID())
		}
	})

	t.Run("HandoffTimeoutConfiguration", func(t *testing.T) {
		// Test that HandoffTimeout from config is actually used
		customTimeout := 2 * time.Second
		config := &Config{
			MaxWorkers:        2,
			HandoffQueueSize:  10,
			HandoffTimeout:    customTimeout, // Custom timeout
			MaxHandoffRetries: 1,             // Single retry to speed up test
		}

		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(context.Background())

		// Create a connection that will test the timeout
		conn := createMockPoolConnection()
		if err := conn.MarkForHandoff("test-endpoint:6379", 123); err != nil {
			t.Fatalf("Failed to mark connection for handoff: %v", err)
		}

		// Set a dialer that will check the context timeout
		var timeoutVerified atomic.Int32
		// Atomic, like timeoutVerified above: the init func below runs on the
		// handoff worker goroutine while the assertions run on the test
		// goroutine, so a plain string would be a data race — and it would fire
		// exactly on the failing path this diagnostic exists to capture.
		var timeoutNotSetError atomic.Pointer[string]
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			// Check that the context has the expected timeout
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Error("Context should have a deadline")
				return errors.New("no deadline")
			}

			// The deadline should be approximately customTimeout from now
			expectedDeadline := time.Now().Add(customTimeout)
			timeDiff := deadline.Sub(expectedDeadline)
			if timeDiff < -500*time.Millisecond || timeDiff > 500*time.Millisecond {
				msg := fmt.Sprintf("Context deadline not as expected. Expected around %v, got %v (diff: %v)",
					expectedDeadline, deadline, timeDiff)
				timeoutNotSetError.Store(&msg)
				t.Error(msg)
			} else {
				timeoutVerified.Store(1)
			}

			return nil // Successful handoff
		})

		// Trigger handoff
		shouldPool, shouldRemove, err := processor.OnPut(context.Background(), conn)
		if err != nil {
			t.Errorf("OnPut should not return error: %v", err)
		}

		// Connection should be queued for handoff
		if !shouldPool || shouldRemove {
			t.Errorf("Connection should be pooled for handoff processing")
		}

		// Wait for handoff to complete
		time.Sleep(500 * time.Millisecond)

		if timeoutVerified.Load() == 0 {
			t.Error("HandoffTimeout was not properly applied to context")
			// Distinguish the two failures that look identical otherwise: the
			// init func ran and saw a wrong deadline, or it never ran inside the
			// fixed wait above. Printing an unset message reads like the former
			// with no numbers, while on a loaded machine the latter is the more
			// likely flake.
			if msg := timeoutNotSetError.Load(); msg != nil {
				t.Error(*msg)
			} else {
				t.Error("the init func never ran: the handoff did not reach it within the wait above")
			}
		}

		t.Logf("HandoffTimeout configuration test completed successfully")
	})
}

// TestPoolHookNeverReturnsConnectionMarkedForHandoff verifies the core
// guarantee that the pool hook never hands a connection back to a caller while
// it is marked for (or undergoing) handoff, and that OnPut pools — never
// removes — such a connection (the handoff worker owns it once queued).
//
// Both OnGet guard layers are exercised:
//   - ShouldHandoff(): connection marked for handoff but not yet queued
//   - !IsUsable():     connection queued / handoff in progress
func TestPoolHookNeverReturnsConnectionMarkedForHandoff(t *testing.T) {
	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}
	ctx := context.Background()

	t.Run("OnGet refuses a connection marked or queued for handoff", func(t *testing.T) {
		processor := NewPoolHook(baseDialer, "tcp", nil, nil)
		defer processor.Shutdown(ctx)

		conn := createMockPoolConnection()

		// Healthy, usable connection: accepted.
		if accept, err := processor.OnGet(ctx, conn, false); !accept || err != nil {
			t.Fatalf("OnGet should accept a healthy connection: accept=%v err=%v", accept, err)
		}

		// Marked for handoff (ShouldHandoff()==true, still usable): refused via
		// the ShouldHandoff guard.
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("MarkForHandoff: %v", err)
		}
		if !conn.ShouldHandoff() {
			t.Fatal("connection should be marked for handoff")
		}
		if accept, err := processor.OnGet(ctx, conn, false); accept || err != ErrConnectionMarkedForHandoffWithState {
			t.Fatalf("OnGet must refuse a connection marked for handoff: accept=%v err=%v", accept, err)
		}

		// Queued for handoff: MarkQueuedForHandoff clears ShouldHandoff and makes
		// the connection UNUSABLE, so it is now refused via the usable guard.
		if err := conn.MarkQueuedForHandoff(); err != nil {
			t.Fatalf("MarkQueuedForHandoff: %v", err)
		}
		if conn.ShouldHandoff() {
			t.Fatal("queued connection should have ShouldHandoff()==false")
		}
		if conn.IsUsable() {
			t.Fatal("queued connection should be unusable")
		}
		if accept, err := processor.OnGet(ctx, conn, false); accept || err != ErrConnectionMarkedForHandoff {
			t.Fatalf("OnGet must refuse a connection queued for handoff: accept=%v err=%v", accept, err)
		}
	})

	t.Run("OnPut pools (never removes) a connection being handed off", func(t *testing.T) {
		config := &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        1,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}
		processor := NewPoolHook(baseDialer, "tcp", config, nil)
		defer processor.Shutdown(ctx)

		conn := createMockPoolConnection()
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error { return nil })
		if err := conn.MarkForHandoff("new-endpoint:6379", 1); err != nil {
			t.Fatalf("MarkForHandoff: %v", err)
		}

		// Returning a marked connection queues the async handoff. The worker now
		// owns it, so OnPut must pool it, never remove it.
		shouldPool, shouldRemove, err := processor.OnPut(ctx, conn)
		if err != nil {
			t.Fatalf("OnPut should not error: %v", err)
		}
		if !shouldPool || shouldRemove {
			t.Fatalf("a connection being handed off must be pooled, not removed (shouldPool=%v, shouldRemove=%v)", shouldPool, shouldRemove)
		}

		// Once the handoff completes the connection is healthy and acceptable again.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if conn.IsUsable() && !processor.IsHandoffPending(conn) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !conn.IsUsable() || processor.IsHandoffPending(conn) {
			t.Fatalf("handoff did not complete (IsUsable=%v, pending=%v)", conn.IsUsable(), processor.IsHandoffPending(conn))
		}
		if accept, err := processor.OnGet(ctx, conn, false); !accept || err != nil {
			t.Fatalf("OnGet should accept the connection after handoff completes: accept=%v err=%v", accept, err)
		}
	})
}

func TestSuccessfulHandoffUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}, "tcp", &Config{
		Mode:              ModeAuto,
		EndpointType:      EndpointTypeAuto,
		MaxWorkers:        1,
		HandoffQueueSize:  10,
		MaxHandoffRetries: 3,
	}, manager)
	defer processor.Shutdown(context.Background())

	conn := createMockPoolConnection()
	conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error { return nil })

	handler := &NotificationHandler{manager: manager, operationsManager: manager}
	if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 12345, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff: %v", err)
	}
	if got := manager.GetActiveOperationCount(); got != 1 {
		t.Fatalf("active operations after MOVING: got %d, want 1", got)
	}

	if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
		t.Fatalf("OnPut: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if conn.IsUsable() && !processor.IsHandoffPending(conn) && manager.GetActiveOperationCount() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !conn.IsUsable() || processor.IsHandoffPending(conn) {
		t.Fatalf("handoff did not complete (IsUsable=%v, pending=%v)", conn.IsUsable(), processor.IsHandoffPending(conn))
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after successful handoff: got %d, want 0", got)
	}
	if manager.IsHandoffInProgress() {
		t.Fatal("IsHandoffInProgress is true after the handoff succeeded")
	}
}

// A failed handoff is retried from a timer. When the retry cannot be queued the
// connection is closed, and the MOVING operation has to be untracked with it.
func TestFailedRetryQueueUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("dial failed")
	}, "tcp", &Config{
		Mode:              ModeAuto,
		EndpointType:      EndpointTypeAuto,
		MaxWorkers:        1,
		HandoffQueueSize:  10,
		MaxHandoffRetries: 3,
		HandoffTimeout:    100 * time.Millisecond, // the retry timer then fires after 500ms
	}, manager)

	conn := createMockPoolConnection()
	conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error { return nil })

	handler := &NotificationHandler{manager: manager, operationsManager: manager}
	if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 12345, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff: %v", err)
	}
	if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
		t.Fatalf("OnPut: %v", err)
	}

	// Wait for the first attempt to fail, then shut down so the retry cannot be queued.
	deadline := time.Now().Add(2 * time.Second)
	for conn.HandoffRetries() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if conn.HandoffRetries() == 0 {
		t.Fatal("first handoff attempt did not run")
	}
	if got := manager.GetActiveOperationCount(); got != 1 {
		t.Fatalf("active operations while the retry is scheduled: got %d, want 1", got)
	}
	if err := processor.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	for manager.GetActiveOperationCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after the retry could not be queued: got %d, want 0", got)
	}
}

type closeTrackingNetConn struct {
	mockNetConn
	closes atomic.Int32
}

func (c *closeTrackingNetConn) Close() error {
	c.closes.Add(1)
	return nil
}

// uncomparableNetConn is a value-type net.Conn containing a slice field so
// comparing two interface values of this type panics at runtime.
type uncomparableNetConn struct {
	*closeTrackingNetConn
	tags []string
}

func TestHandoffClosesTransportOnFailureAndSuccess(t *testing.T) {
	t.Run("closes old conn when initConn fails after socket replacement", func(t *testing.T) {
		manager := createTestManager("127.0.0.1:6379")
		newNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "new-endpoint:6379"}}
		processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
			return newNetConn, nil
		}, "tcp", &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        1,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}, manager)
		defer processor.Shutdown(context.Background())

		oldNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "old-endpoint:6379"}}
		conn := pool.NewConn(oldNetConn)
		conn.SetUsable(true)
		conn.SetUsed(true)
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			cn.GetStateMachine().Transition(pool.StateClosed)
			return errors.New("auth failed")
		})

		handler := &NotificationHandler{manager: manager, operationsManager: manager}
		if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 1, time.Now().Add(time.Minute)); err != nil {
			t.Fatalf("markConnForHandoff: %v", err)
		}
		if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
			t.Fatalf("OnPut: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if !processor.IsHandoffPending(conn) && newNetConn.closes.Load() > 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		if got := newNetConn.closes.Load(); got != 1 {
			t.Fatalf("new net.Conn Close calls: got %d, want 1", got)
		}
		if got := oldNetConn.closes.Load(); got != 1 {
			t.Fatalf("old net.Conn Close calls: got %d, want 1 (leaked after failed initConn)", got)
		}
	})

	t.Run("closes new conn when state transition fails before socket replacement", func(t *testing.T) {
		manager := createTestManager("127.0.0.1:6379")
		oldNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "old-endpoint:6379"}}
		newNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "new-endpoint:6379"}}

		conn := pool.NewConn(oldNetConn)
		conn.SetUsable(true)
		conn.SetUsed(true)
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			t.Error("initConn should not run after connection is closed")
			return nil
		})

		processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
			// Simulate the pool closing the connection while the dial to the new endpoint is in flight.
			_ = conn.Close()
			return newNetConn, nil
		}, "tcp", &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        1,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}, manager)
		defer processor.Shutdown(context.Background())

		handler := &NotificationHandler{manager: manager, operationsManager: manager}
		if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 2, time.Now().Add(time.Minute)); err != nil {
			t.Fatalf("markConnForHandoff: %v", err)
		}
		if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
			t.Fatalf("OnPut: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if !processor.IsHandoffPending(conn) && manager.GetActiveOperationCount() == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		if got := oldNetConn.closes.Load(); got != 1 {
			t.Fatalf("old net.Conn Close calls: got %d, want 1", got)
		}
		if got := newNetConn.closes.Load(); got != 1 {
			t.Fatalf("new net.Conn Close calls: got %d, want 1 (leaked when SetNetConnAndInitConn failed before SetNetConn)", got)
		}
	})

	t.Run("closes only old conn on successful handoff", func(t *testing.T) {
		manager := createTestManager("127.0.0.1:6379")
		newNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "new-endpoint:6379"}}
		processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
			return newNetConn, nil
		}, "tcp", &Config{
			Mode:              ModeAuto,
			EndpointType:      EndpointTypeAuto,
			MaxWorkers:        1,
			HandoffQueueSize:  10,
			MaxHandoffRetries: 3,
		}, manager)
		defer processor.Shutdown(context.Background())

		oldNetConn := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "old-endpoint:6379"}}
		conn := pool.NewConn(oldNetConn)
		conn.SetUsable(true)
		conn.SetUsed(true)
		conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
			cn.GetStateMachine().Transition(pool.StateIdle)
			return nil
		})

		handler := &NotificationHandler{manager: manager, operationsManager: manager}
		if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 3, time.Now().Add(time.Minute)); err != nil {
			t.Fatalf("markConnForHandoff: %v", err)
		}
		if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
			t.Fatalf("OnPut: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if conn.IsUsable() && !processor.IsHandoffPending(conn) && manager.GetActiveOperationCount() == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		if got := oldNetConn.closes.Load(); got != 1 {
			t.Fatalf("old net.Conn Close calls: got %d, want 1", got)
		}
		if got := newNetConn.closes.Load(); got != 0 {
			t.Fatalf("new net.Conn Close calls: got %d, want 0 while conn is active", got)
		}
	})

	t.Run("handles non-comparable custom net.Conn without panicking", func(t *testing.T) {
		for _, initErr := range []error{nil, errors.New("auth failed")} {
			manager := createTestManager("127.0.0.1:6379")
			oldTrack := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "old-endpoint:6379"}}
			newTrack := &closeTrackingNetConn{mockNetConn: mockNetConn{addr: "new-endpoint:6379"}}

			processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
				return uncomparableNetConn{closeTrackingNetConn: newTrack, tags: []string{"new"}}, nil
			}, "tcp", &Config{
				Mode:              ModeAuto,
				EndpointType:      EndpointTypeAuto,
				MaxWorkers:        1,
				HandoffQueueSize:  10,
				MaxHandoffRetries: 3,
			}, manager)

			conn := pool.NewConn(uncomparableNetConn{closeTrackingNetConn: oldTrack, tags: []string{"old"}})
			conn.SetUsable(true)
			conn.SetUsed(true)
			conn.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error {
				if initErr != nil {
					cn.GetStateMachine().Transition(pool.StateClosed)
					return initErr
				}
				cn.GetStateMachine().Transition(pool.StateIdle)
				return nil
			})

			handler := &NotificationHandler{manager: manager, operationsManager: manager}
			if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 4, time.Now().Add(time.Minute)); err != nil {
				t.Fatalf("markConnForHandoff: %v", err)
			}
			if _, _, err := processor.OnPut(context.Background(), conn); err != nil {
				t.Fatalf("OnPut: %v", err)
			}

			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if !processor.IsHandoffPending(conn) && manager.GetActiveOperationCount() == 0 &&
					(initErr == nil || newTrack.closes.Load() > 0) {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			_ = processor.Shutdown(context.Background())

			if got := oldTrack.closes.Load(); got != 1 {
				t.Fatalf("initErr=%v: old net.Conn Close calls: got %d, want 1", initErr, got)
			}
			wantNewCloses := int32(0)
			if initErr != nil {
				wantNewCloses = 1
			}
			if got := newTrack.closes.Load(); got != wantNewCloses {
				t.Fatalf("initErr=%v: new net.Conn Close calls: got %d, want %d", initErr, got, wantNewCloses)
			}
		}
	})
}

func TestOnPutQueueFailureUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}, "tcp", DefaultConfig(), manager)

	if err := processor.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	conn := createMockPoolConnection()
	handler := &NotificationHandler{manager: manager, operationsManager: manager}
	if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 101, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff: %v", err)
	}
	if got := manager.GetActiveOperationCount(); got != 1 {
		t.Fatalf("active operations after MOVING: got %d, want 1", got)
	}

	shouldPool, shouldRemove, err := processor.OnPut(context.Background(), conn)
	if err != nil {
		t.Fatalf("OnPut: %v", err)
	}
	if shouldPool || !shouldRemove {
		t.Fatalf("OnPut returned shouldPool=%v shouldRemove=%v, want false, true", shouldPool, shouldRemove)
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after OnPut queue failure: got %d, want 0", got)
	}
	if manager.IsHandoffInProgress() {
		t.Fatal("IsHandoffInProgress is true after OnPut queue failure")
	}
}

func TestOnRemoveUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return &mockNetConn{addr: addr}, nil
	}, "tcp", DefaultConfig(), manager)
	defer processor.Shutdown(context.Background())

	conn := createMockPoolConnection()
	handler := &NotificationHandler{manager: manager, operationsManager: manager}
	if err := handler.markConnForHandoff(conn, "new-endpoint:6379", 202, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff: %v", err)
	}
	if got := manager.GetActiveOperationCount(); got != 1 {
		t.Fatalf("active operations after MOVING: got %d, want 1", got)
	}

	// Simulate pool removal (e.g. command error or pool.Close) before OnPut queues handoff.
	processor.OnRemove(context.Background(), conn, errors.New("connection closed"))

	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after OnRemove: got %d, want 0", got)
	}
	if manager.IsHandoffInProgress() {
		t.Fatal("IsHandoffInProgress is true after OnRemove")
	}
}

func TestShutdownDrainsQueuedHandoffAndUntracksMovingOperation(t *testing.T) {
	manager := createTestManager("127.0.0.1:6379")
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})

	processor := NewPoolHook(func(ctx context.Context, network, addr string) (net.Conn, error) {
		select {
		case <-dialStarted:
		default:
			close(dialStarted)
		}
		<-releaseDial
		return &mockNetConn{addr: addr}, nil
	}, "tcp", &Config{
		Mode:              ModeAuto,
		EndpointType:      EndpointTypeAuto,
		MaxWorkers:        1,
		HandoffQueueSize:  4,
		MaxHandoffRetries: 1,
	}, manager)

	conn1 := createMockPoolConnection()
	conn1.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error { return nil })
	conn2 := createMockPoolConnection()
	conn2.SetInitConnFunc(func(ctx context.Context, cn *pool.Conn) error { return nil })

	handler := &NotificationHandler{manager: manager, operationsManager: manager}
	if err := handler.markConnForHandoff(conn1, "new-endpoint:6379", 301, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff conn1: %v", err)
	}
	if err := handler.markConnForHandoff(conn2, "new-endpoint:6379", 302, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("markConnForHandoff conn2: %v", err)
	}

	// Queue conn1 so the single worker blocks in dial.
	if _, _, err := processor.OnPut(context.Background(), conn1); err != nil {
		t.Fatalf("OnPut conn1: %v", err)
	}
	<-dialStarted

	// Queue conn2 while the single worker is busy so conn2 sits in handoffQueue.
	if _, _, err := processor.OnPut(context.Background(), conn2); err != nil {
		t.Fatalf("OnPut conn2: %v", err)
	}
	if got := manager.GetActiveOperationCount(); got != 2 {
		t.Fatalf("active operations before shutdown: got %d, want 2", got)
	}

	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- processor.Shutdown(context.Background())
	}()

	// Wait until shutdown has closed the signal channel, then release conn1's dial.
	<-processor.workerManager.shutdown
	close(releaseDial)

	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := manager.GetActiveOperationCount(); got != 0 {
		t.Fatalf("active operations after Shutdown: got %d, want 0", got)
	}
	if processor.IsHandoffPending(conn2) {
		t.Fatal("conn2 still marked pending after Shutdown drained handoffQueue")
	}
}
