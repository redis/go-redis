package maintnotifications

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/maintnotifications/logs"
	"github.com/redis/go-redis/v9/internal/pool"
)

// PoolNameMain is the name used for the main connection pool in metrics.
const PoolNameMain = "main"

type retryTimerEntry struct {
	timer   *time.Timer
	request HandoffRequest
}

// handoffWorkerManager manages background workers and queue for connection handoffs
type handoffWorkerManager struct {
	// Event-driven handoff support
	handoffQueue chan HandoffRequest // Queue for handoff requests
	shutdown     chan struct{}       // Shutdown signal
	shutdownDone chan struct{}       // Closed when workers, retries, and queue drain complete
	shutdownOnce sync.Once           // Ensure clean shutdown
	workerWg     sync.WaitGroup      // Track worker goroutines and active retry callbacks
	enqueueWg    sync.WaitGroup      // Track in-flight enqueueHandoff calls

	// mu synchronizes shutdown transitions with worker spawning, enqueue
	// admission, and pending retry timer tracking so WaitGroup.Add never
	// races with WaitGroup.Wait and retry timers stop cleanly on shutdown.
	mu          sync.RWMutex
	isShutdown  bool
	retryTimers map[*retryTimerEntry]struct{}

	// On-demand worker management
	maxWorkers    int
	activeWorkers atomic.Int32
	workerTimeout time.Duration // How long workers wait for work before exiting

	// Simple state tracking
	pending sync.Map // map[uint64]int64 (connID -> seqID)

	// Configuration for the maintenance notifications
	config *Config

	// Pool hook reference for handoff processing
	poolHook *PoolHook

	// Circuit breaker manager for endpoint failure handling
	circuitBreakerManager *CircuitBreakerManager
}

// newHandoffWorkerManager creates a new handoff worker manager
func newHandoffWorkerManager(config *Config, poolHook *PoolHook) *handoffWorkerManager {
	return &handoffWorkerManager{
		handoffQueue:          make(chan HandoffRequest, config.HandoffQueueSize),
		shutdown:              make(chan struct{}),
		shutdownDone:          make(chan struct{}),
		retryTimers:           make(map[*retryTimerEntry]struct{}),
		maxWorkers:            config.MaxWorkers,
		activeWorkers:         atomic.Int32{},   // Start with no workers - create on demand
		workerTimeout:         15 * time.Second, // Workers exit after 15s of inactivity
		config:                config,
		poolHook:              poolHook,
		circuitBreakerManager: newCircuitBreakerManager(config),
	}
}

// getCurrentWorkers returns the current number of active workers (for testing)
func (hwm *handoffWorkerManager) getCurrentWorkers() int {
	return int(hwm.activeWorkers.Load())
}

// getPendingMap returns the pending map for testing purposes
func (hwm *handoffWorkerManager) getPendingMap() *sync.Map {
	return &hwm.pending
}

// getMaxWorkers returns the max workers for testing purposes
func (hwm *handoffWorkerManager) getMaxWorkers() int {
	return hwm.maxWorkers
}

// getHandoffQueue returns the handoff queue for testing purposes
func (hwm *handoffWorkerManager) getHandoffQueue() chan HandoffRequest {
	return hwm.handoffQueue
}

// getCircuitBreakerStats returns circuit breaker statistics for monitoring
func (hwm *handoffWorkerManager) getCircuitBreakerStats() []CircuitBreakerStats {
	return hwm.circuitBreakerManager.GetAllStats()
}

// resetCircuitBreakers resets all circuit breakers (useful for testing)
func (hwm *handoffWorkerManager) resetCircuitBreakers() {
	hwm.circuitBreakerManager.Reset()
}

// isHandoffPending returns true if the given connection has a pending handoff
func (hwm *handoffWorkerManager) isHandoffPending(conn *pool.Conn) bool {
	_, pending := hwm.pending.Load(conn.GetID())
	return pending
}

// isHandoffSeqPending returns true if the given connection has the specified
// handoff sequence pending.
func (hwm *handoffWorkerManager) isHandoffSeqPending(connID uint64, seqID int64) bool {
	val, ok := hwm.pending.Load(connID)
	if !ok {
		return false
	}
	existingSeq, ok := val.(int64)
	return ok && existingSeq == seqID
}

// ensureWorkerAvailable ensures at least one worker is available to process requests
// Creates a new worker if needed and under the max limit
func (hwm *handoffWorkerManager) ensureWorkerAvailable() {
	hwm.mu.Lock()
	defer hwm.mu.Unlock()
	if hwm.isShutdown {
		return
	}
	needed := int32(hwm.maxWorkers) - hwm.activeWorkers.Load()
	for i := int32(0); i < needed; i++ {
		hwm.activeWorkers.Add(1)
		hwm.workerWg.Add(1)
		go hwm.onDemandWorker()
	}
}

// onDemandWorker processes handoff requests and exits when idle
func (hwm *handoffWorkerManager) onDemandWorker() {
	defer func() {
		// Handle panics to ensure proper cleanup
		if r := recover(); r != nil {
			internal.Logger.Printf(context.Background(), "%s", logs.WorkerPanicRecovered(r))
		}

		// Decrement active worker count when exiting
		hwm.activeWorkers.Add(-1)
		hwm.workerWg.Done()
	}()

	// Create reusable timer to prevent timer leaks
	timer := time.NewTimer(hwm.workerTimeout)
	defer timer.Stop()

	for {
		// Reset timer for next iteration
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(hwm.workerTimeout)

		select {
		case <-hwm.shutdown:
			if internal.LogLevel.InfoOrAbove() {
				internal.Logger.Printf(context.Background(), "%s", logs.WorkerExitingDueToShutdown())
			}
			return
		case <-timer.C:
			// Worker has been idle for too long, exit to save resources
			if internal.LogLevel.InfoOrAbove() {
				internal.Logger.Printf(context.Background(), "%s", logs.WorkerExitingDueToInactivityTimeout(hwm.workerTimeout))
			}
			return
		case request := <-hwm.handoffQueue:
			// Check for shutdown before processing
			select {
			case <-hwm.shutdown:
				if internal.LogLevel.InfoOrAbove() {
					internal.Logger.Printf(context.Background(), "%s", logs.WorkerExitingDueToShutdownWhileProcessing())
				}
				// Clean up the request before exiting
				hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
				if hwm.poolHook != nil && hwm.poolHook.operationsManager != nil {
					hwm.poolHook.operationsManager.UntrackOperationWithConnID(request.SeqID, request.ConnID)
				}
				return
			default:
				// Process the request
				hwm.processHandoffRequest(request)
			}
		}
	}
}

// processHandoffRequest processes a single handoff request
func (hwm *handoffWorkerManager) processHandoffRequest(request HandoffRequest) {
	if internal.LogLevel.InfoOrAbove() {
		internal.Logger.Printf(context.Background(), "%s", logs.HandoffStarted(request.Conn.GetID(), request.Endpoint))
	}

	// Create a context with handoff timeout from config
	handoffTimeout := 15 * time.Second // Default timeout
	if hwm.config != nil && hwm.config.HandoffTimeout > 0 {
		handoffTimeout = hwm.config.HandoffTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), handoffTimeout)
	defer cancel()

	// Create a context that also respects the shutdown signal
	shutdownCtx, shutdownCancel := context.WithCancel(ctx)
	defer shutdownCancel()

	// Monitor shutdown signal in a separate goroutine
	go func() {
		select {
		case <-hwm.shutdown:
			shutdownCancel()
		case <-shutdownCtx.Done():
		}
	}()

	// Perform the handoff with cancellable context
	shouldRetry, err := hwm.performConnectionHandoff(shutdownCtx, request.Conn)
	minRetryBackoff := 500 * time.Millisecond
	if err != nil {
		if shouldRetry {
			now := time.Now()
			deadline, ok := shutdownCtx.Deadline()
			thirdOfTimeout := handoffTimeout / 3
			if !ok || deadline.Before(now) {
				// wait half the timeout before retrying if no deadline or deadline has passed
				deadline = now.Add(thirdOfTimeout)
			}
			afterTime := deadline.Sub(now)
			if afterTime < minRetryBackoff {
				afterTime = minRetryBackoff
			}

			if internal.LogLevel.InfoOrAbove() {
				// Get current retry count for better logging
				currentRetries := request.Conn.HandoffRetries()
				maxRetries := 3 // Default fallback
				if hwm.config != nil {
					maxRetries = hwm.config.MaxHandoffRetries
				}
				internal.Logger.Printf(context.Background(), "%s", logs.HandoffFailed(request.ConnID, request.Endpoint, currentRetries, maxRetries, err))
			}
			// Schedule retry - keep connection in pending map across backoff and retry.
			hwm.scheduleRetry(request, afterTime)
			return
		} else {
			// Won't retry - remove from pending and close connection synchronously
			// with a live context (ctx is cancelled when this function returns).
			hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
			hwm.closeConnFromRequest(context.Background(), request, err)
		}
	} else {
		// Success - remove from pending map
		hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
	}

	// The handoff is over (succeeded or will not be retried): untrack the
	// operation. The request carries the seqID; the connection's handoff
	// state is already cleared after a success.
	if hwm.poolHook != nil && hwm.poolHook.operationsManager != nil {
		hwm.poolHook.operationsManager.UntrackOperationWithConnID(request.SeqID, request.ConnID)
	}
}

// queueHandoff queues a handoff request for processing
// if err is returned, connection will be removed from pool
func (hwm *handoffWorkerManager) queueHandoff(conn *pool.Conn) error {
	return hwm.enqueueHandoff(conn, false)
}

func (hwm *handoffWorkerManager) requeueHandoff(conn *pool.Conn) error {
	return hwm.enqueueHandoff(conn, true)
}

func (hwm *handoffWorkerManager) enqueueHandoff(conn *pool.Conn, isRetry bool) error {
	// Get handoff info atomically to prevent race conditions
	shouldHandoff, endpoint, seqID := conn.GetHandoffInfo()

	// on retries the connection will not be marked for handoff, but it will have retries > 0
	// if shouldHandoff is false and retries is 0, then we are not retrying and not do a handoff
	if !shouldHandoff && conn.HandoffRetries() == 0 {
		if internal.LogLevel.InfoOrAbove() {
			internal.Logger.Printf(context.Background(), "%s", logs.ConnectionNotMarkedForHandoff(conn.GetID()))
		}
		return errors.New(logs.ConnectionNotMarkedForHandoffError(conn.GetID()))
	}

	hwm.mu.RLock()
	if hwm.isShutdown {
		hwm.mu.RUnlock()
		return ErrShutdown
	}
	hwm.enqueueWg.Add(1)
	hwm.mu.RUnlock()
	defer hwm.enqueueWg.Done()

	// Create handoff request with atomically retrieved data
	request := HandoffRequest{
		Conn:     conn,
		ConnID:   conn.GetID(),
		Endpoint: endpoint,
		SeqID:    seqID,
		Pool:     hwm.poolHook.pool, // Include pool for connection removal on failure
	}

	// Store in pending BEFORE sending to handoffQueue so a worker that receives
	// and completes the request cannot delete before store runs (which would
	// strand ConnID in pending forever). Deduplicate only against the same
	// SeqID so a newer handoff sequence arriving after ClearHandoffState() but
	// before the previous worker deletes its pending entry is still enqueued
	// and will not be cleared by the previous worker's CompareAndDelete.
	if isRetry {
		hwm.pending.Store(request.ConnID, request.SeqID)
	} else {
		for {
			actual, loaded := hwm.pending.LoadOrStore(request.ConnID, request.SeqID)
			if !loaded {
				break
			}
			if existingSeq, ok := actual.(int64); ok && existingSeq == request.SeqID {
				return nil
			}
			if hwm.pending.CompareAndSwap(request.ConnID, actual, request.SeqID) {
				break
			}
		}
	}

	queued := false
	defer func() {
		if !queued {
			hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
		}
	}()

	select {
	// priority to shutdown
	case <-hwm.shutdown:
		return ErrShutdown
	default:
		select {
		case <-hwm.shutdown:
			return ErrShutdown
		case hwm.handoffQueue <- request:
			queued = true
			// Ensure we have a worker to process this request
			hwm.ensureWorkerAvailable()
			return nil
		default:
			timer := time.NewTimer(100 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-hwm.shutdown:
				return ErrShutdown
			case hwm.handoffQueue <- request:
				queued = true
				// Ensure we have a worker to process this request
				hwm.ensureWorkerAvailable()
				return nil
			case <-timer.C: // give workers a chance to process
				// Queue is full - log and attempt scaling
				queueLen := len(hwm.handoffQueue)
				queueCap := cap(hwm.handoffQueue)
				if internal.LogLevel.WarnOrAbove() {
					internal.Logger.Printf(context.Background(), "%s", logs.HandoffQueueFull(queueLen, queueCap))
				}
			}
		}
	}

	// Ensure we have workers available to handle the load
	hwm.ensureWorkerAvailable()
	return ErrHandoffQueueFull
}

// scheduleRetry schedules a delayed handoff requeue tracked by the worker
// manager so shutdownWorkers can stop and clean up armed retry timers.
func (hwm *handoffWorkerManager) scheduleRetry(request HandoffRequest, delay time.Duration) {
	entry := &retryTimerEntry{request: request}

	hwm.mu.Lock()
	if hwm.isShutdown {
		hwm.mu.Unlock()
		hwm.abortRetryRequest(request, ErrShutdown)
		return
	}
	hwm.retryTimers[entry] = struct{}{}
	entry.timer = time.AfterFunc(delay, func() {
		hwm.mu.Lock()
		if _, ok := hwm.retryTimers[entry]; !ok {
			hwm.mu.Unlock()
			return
		}
		delete(hwm.retryTimers, entry)
		if hwm.isShutdown {
			hwm.mu.Unlock()
			return
		}
		hwm.workerWg.Add(1)
		hwm.mu.Unlock()
		defer hwm.workerWg.Done()

		if err := hwm.requeueHandoff(request.Conn); err != nil {
			if internal.LogLevel.WarnOrAbove() {
				internal.Logger.Printf(context.Background(), "%s", logs.CannotQueueHandoffForRetry(err))
			}
			hwm.abortRetryRequest(request, err)
		}
	})
	hwm.mu.Unlock()
}

func (hwm *handoffWorkerManager) abortRetryRequest(request HandoffRequest, err error) {
	hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
	hwm.closeConnFromRequest(context.Background(), request, err)
	if hwm.poolHook != nil && hwm.poolHook.operationsManager != nil {
		hwm.poolHook.operationsManager.UntrackOperationWithConnID(request.SeqID, request.ConnID)
	}
}

// shutdownWorkers gracefully shuts down the worker manager, waiting for workers to complete
func (hwm *handoffWorkerManager) shutdownWorkers(ctx context.Context) error {
	hwm.shutdownOnce.Do(func() {
		hwm.mu.Lock()
		hwm.isShutdown = true
		close(hwm.shutdown)
		pendingRetries := make([]*retryTimerEntry, 0, len(hwm.retryTimers))
		for entry := range hwm.retryTimers {
			delete(hwm.retryTimers, entry)
			pendingRetries = append(pendingRetries, entry)
		}
		hwm.mu.Unlock()

		for _, entry := range pendingRetries {
			entry.timer.Stop()
		}

		go func() {
			defer close(hwm.shutdownDone)
			// Wait for all in-flight enqueues and active workers/retry callbacks
			// before draining queued requests so nothing can arrive after drain.
			hwm.enqueueWg.Wait()
			hwm.workerWg.Wait()

			for _, entry := range pendingRetries {
				hwm.abortRetryRequest(entry.request, ErrShutdown)
			}

			for {
				select {
				case request := <-hwm.handoffQueue:
					hwm.pending.CompareAndDelete(request.ConnID, request.SeqID)
					if hwm.poolHook != nil && hwm.poolHook.operationsManager != nil {
						hwm.poolHook.operationsManager.UntrackOperationWithConnID(request.SeqID, request.ConnID)
					}
				default:
					// Shutdown circuit breaker manager cleanup goroutine
					if hwm.circuitBreakerManager != nil {
						hwm.circuitBreakerManager.Shutdown()
					}
					return
				}
			}
		}()
	})

	select {
	case <-hwm.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// performConnectionHandoff performs the actual connection handoff
// When error is returned, the connection handoff should be retried if err is not ErrMaxHandoffRetriesReached
func (hwm *handoffWorkerManager) performConnectionHandoff(ctx context.Context, conn *pool.Conn) (shouldRetry bool, err error) {
	// Clear handoff state after successful handoff
	connID := conn.GetID()

	newEndpoint := conn.GetHandoffEndpoint()
	if newEndpoint == "" {
		return false, ErrConnectionInvalidHandoffState
	}

	// Use circuit breaker to protect against failing endpoints
	circuitBreaker := hwm.circuitBreakerManager.GetCircuitBreaker(newEndpoint)

	// Gate the handoff on the circuit breaker. A half-open admission reserves
	// a probe slot so that, once OpenTimeout elapses, concurrent handoffs to a
	// recovering endpoint stay bounded by MaxHalfOpenRequests instead of all
	// being admitted at once; a closed admission reserves nothing, and the
	// settle paths below must not release a slot this handoff never held.
	allowed, res := circuitBreaker.allowRequest()
	if !allowed {
		internal.Logger.Printf(ctx, "%s", logs.CircuitBreakerOpen(connID, newEndpoint))
		return false, ErrCircuitBreakerOpen // Don't retry when circuit breaker is open
	}

	// Perform the handoff
	shouldRetry, err = hwm.performHandoffInternal(ctx, conn, newEndpoint, connID)

	// Update circuit breaker based on result
	if err != nil {
		// Only track dial/network errors in circuit breaker, not initialization errors.
		if shouldRetry {
			circuitBreaker.recordFailure(res)
		} else {
			// Initialization error: not a dial/network failure, so it neither
			// opens nor closes the breaker. Give the admission back so a
			// half-open slot does not starve future recovery probes (a no-op
			// for a closed admission).
			circuitBreaker.releaseRequest(res)
		}
		return shouldRetry, err
	}

	// Success - record in circuit breaker
	circuitBreaker.recordSuccess(res)
	return false, nil
}

// performHandoffInternal performs the actual handoff logic (extracted for circuit breaker integration)
func (hwm *handoffWorkerManager) performHandoffInternal(
	ctx context.Context,
	conn *pool.Conn,
	newEndpoint string,
	connID uint64,
) (shouldRetry bool, err error) {
	retries := conn.IncrementAndGetHandoffRetries(1)
	internal.Logger.Printf(ctx, "%s", logs.HandoffRetryAttempt(connID, retries, newEndpoint, conn.RemoteAddr().String()))
	maxRetries := 3 // Default fallback
	if hwm.config != nil {
		maxRetries = hwm.config.MaxHandoffRetries
	}

	if retries > maxRetries {
		if internal.LogLevel.WarnOrAbove() {
			internal.Logger.Printf(ctx, "%s", logs.ReachedMaxHandoffRetries(connID, newEndpoint, maxRetries))
		}
		// won't retry on ErrMaxHandoffRetriesReached
		return false, ErrMaxHandoffRetriesReached
	}

	// Create endpoint-specific dialer
	endpointDialer := hwm.createEndpointDialer(newEndpoint)

	// Create new connection to the new endpoint
	newNetConn, err := endpointDialer(ctx)
	if err != nil {
		internal.Logger.Printf(ctx, "%s", logs.FailedToDialNewEndpoint(connID, newEndpoint, err))
		// will retry
		// Maybe a network error - retry after a delay
		return true, err
	}

	// Get the old connection and its transport generation before replacement.
	oldConn := conn.GetNetConn()
	oldGen := conn.NetConnGen()

	// Close whichever transport conn is not left holding when handoff exits:
	// oldConn once SetNetConn replaces it (whether initConn succeeds, fails,
	// or panics), or newNetConn if SetNetConnAndInitConn fails before
	// installing it. Compare generations rather than net.Conn interface values
	// so non-comparable custom net.Conn implementations cannot panic.
	var handoffDone bool
	defer func() {
		if handoffDone || conn.NetConnGen() != oldGen {
			if oldConn != nil {
				_ = oldConn.Close()
			}
			return
		}
		if newNetConn != nil {
			_ = newNetConn.Close()
		}
	}()

	// Apply relaxed timeout to the new connection for the configured post-handoff duration
	// This gives the new connection more time to handle operations during cluster transition
	// Setting this here (before initing the connection) ensures that the connection is going
	// to use the relaxed timeout for the first operation (auth/ACL select)
	if hwm.config != nil && hwm.config.PostHandoffRelaxedDuration > 0 {
		relaxedTimeout := hwm.config.RelaxedTimeout
		// Set relaxed timeout with deadline - no background goroutine needed
		deadline := time.Now().Add(hwm.config.PostHandoffRelaxedDuration)
		conn.SetRelaxedTimeoutWithDeadline(relaxedTimeout, relaxedTimeout, deadline)

		// Record relaxed timeout metric (post-handoff)
		if relaxedTimeoutCallback := pool.MetricsOf(conn).ConnectionRelaxedTimeout; relaxedTimeoutCallback != nil {
			relaxedTimeoutCallback(ctx, 1, conn, PoolNameMain, "HANDOFF")
		}

		if internal.LogLevel.InfoOrAbove() {
			internal.Logger.Printf(context.Background(), "%s", logs.ApplyingRelaxedTimeoutDueToPostHandoff(connID, relaxedTimeout, deadline.Format("15:04:05.000")))
		}
	}

	// Replace the connection and execute initialization
	err = conn.SetNetConnAndInitConn(ctx, newNetConn)
	if err != nil {
		// won't retry
		// Initialization failed - remove the connection
		return false, err
	}
	handoffDone = true
	// Record the logical handoff target (hostname:port), not RemoteAddr.
	// Hostless MOVED/ASK must reuse this endpoint (#4230 / #4233 review).
	conn.SetServingEndpoint(newEndpoint)

	// Clear handoff state will:
	// - set the connection as usable again
	// - clear the handoff state (shouldHandoff, endpoint, seqID)
	// - reset the handoff retries to 0
	// Note: Theoretically there may be a short window where the connection is in the pool
	// and IDLE (initConn completed) but still has handoff state set.
	conn.ClearHandoffState()
	internal.Logger.Printf(ctx, "%s", logs.HandoffSucceeded(connID, newEndpoint))

	// successfully completed the handoff, no retry needed and no error
	// Notify metrics: connection handoff succeeded
	if handoffCallback := pool.MetricsOf(conn).ConnectionHandoff; handoffCallback != nil {
		handoffCallback(ctx, conn, PoolNameMain)
	}

	return false, nil
}

// createEndpointDialer creates a dialer function that connects to a specific endpoint
func (hwm *handoffWorkerManager) createEndpointDialer(endpoint string) func(context.Context) (net.Conn, error) {
	return func(ctx context.Context) (net.Conn, error) {
		// Parse endpoint to extract host and port
		host, port, err := net.SplitHostPort(endpoint)
		if err != nil {
			// If no port specified, assume default Redis port
			host = endpoint
			if port == "" {
				port = "6379"
			}
		}

		// Use the base dialer to connect to the new endpoint
		return hwm.poolHook.baseDialer(ctx, hwm.poolHook.network, net.JoinHostPort(host, port))
	}
}

// closeConnFromRequest closes the connection and logs the reason
func (hwm *handoffWorkerManager) closeConnFromRequest(ctx context.Context, request HandoffRequest, err error) {
	pooler := request.Pool
	conn := request.Conn

	// Clear handoff state before closing
	conn.ClearHandoffState()

	if pooler != nil {
		// Use RemoveWithoutTurn instead of Remove to avoid freeing a turn that we don't have.
		// The handoff worker doesn't call Get(), so it doesn't have a turn to free.
		// Remove() is meant to be called after Get() and frees a turn.
		// RemoveWithoutTurn() removes and closes the connection without affecting the queue.
		pooler.RemoveWithoutTurn(ctx, conn, err)
		if internal.LogLevel.WarnOrAbove() {
			internal.Logger.Printf(ctx, "%s", logs.RemovingConnectionFromPool(conn.GetID(), err))
		}
	} else {
		errClose := conn.Close() // Close the connection if no pool provided
		if errClose != nil {
			internal.Logger.Printf(ctx, "redis: failed to close connection: %v", errClose)
		}
		if internal.LogLevel.WarnOrAbove() {
			internal.Logger.Printf(ctx, "%s", logs.NoPoolProvidedCannotRemove(conn.GetID(), err))
		}
	}
}
