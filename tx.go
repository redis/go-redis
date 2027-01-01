package redis

import (
	"context"
	"encoding"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

// TxFailedErr transaction redis failed.
const TxFailedErr = proto.RedisError("redis: transaction failed")

// Tx implements Redis transactions as described in
// https://redis.io/docs/latest/develop/using-commands/transactions. It's NOT safe for concurrent use
// by multiple goroutines, because Exec resets list of watched keys.
//
// If you don't need WATCH, use Pipeline instead.
type Tx struct {
	baseClient
	cmdable
	statefulCmdable

	// watchArmed reports whether a WATCH issued through Tx.Watch may still be
	// active on the connection. It is set on a successful WATCH and cleared once
	// the watched keys are discarded server-side: on UNWATCH (Tx.Unwatch) and on
	// EXEC, including an aborted EXEC (the TxPipeline closure). Close uses it to
	// skip an otherwise redundant UNWATCH round trip.
	//
	// Only Tx.Watch, Tx.Unwatch and the TxPipeline EXEC closure maintain this
	// flag. go-redis never issues a standalone DISCARD (Pipeline.Discard is a
	// client-side buffer reset, not a server command). Issuing a WATCH directly
	// via Process bypasses tracking, so Close would not release it and the watch
	// would leak onto the pooled connection; that is the one case where skipping
	// UNWATCH is unsafe, and using raw Process for WATCH/EXEC/UNWATCH is therefore
	// unsupported.
	//
	// Tx is not safe for concurrent use (see above), so watchArmed is accessed
	// only from the goroutine that owns the Tx and needs no synchronization.
	watchArmed bool

	// redirects is set by ClusterClient.Watch before it runs its callback, and
	// nil for any other Tx.
	redirects *txRedirectState
}

// txRedirectState records what the commands of one ClusterClient.Watch callback
// did, so that Watch can tell a MOVED sent by Redis from any other callback
// error, and run the callback again on the new node only when that cannot apply
// a write twice.
//
// ASK is not followed: the importing node accepts the transaction only with
// ASKING, which Watch does not send.
type txRedirectState struct {
	mu sync.Mutex
	// seen maps the errors that the callback received to the MOVED behind them.
	seen []txSeenRedirect
	// notRepeatable is set once the callback sent a command outside MULTI/EXEC
	// that is not known to be read-only or is marked NoRetry, whatever its reply,
	// or once EXEC may have run a transaction. See also sentName.
	notRepeatable bool
	// running counts the transactions that noteTx has not recorded. It stays above
	// zero if user code that reads a reply panics, and Redis may have run them.
	running int
}

type txSeenRedirect struct {
	reply error // the error the callback received: moved itself, or EXECABORT
	moved error // the MOVED reply, with the serving endpoint if there is one
}

// isMovedReply reports whether err is a MOVED reply itself, and not an error that
// wraps one: a reply is a pointer, so follow can compare it.
func isMovedReply(err error) bool {
	_, ok := unwrapServingEndpoint(err).(*proto.MovedError)
	return ok
}

// setNotRepeatable is called before a command that must not be repeated is sent
// outside MULTI/EXEC. Even a MOVED does not prove that it did not run: a script can
// write and then return that error, and an earlier attempt can have run.
func (s *txRedirectState) setNotRepeatable() {
	s.mu.Lock()
	s.notRepeatable = true
	s.mu.Unlock()
}

// noteReply records the reply to a command sent outside MULTI/EXEC. err can carry
// the serving endpoint.
func (s *txRedirectState) noteReply(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if isMovedReply(err) {
		s.seen = append(s.seen, txSeenRedirect{reply: unwrapServingEndpoint(err), moved: err})
	}
}

// sentName returns the name that cmd is sent with, or "" when the arguments do not
// tell what Redis got: a BinaryMarshaler runs user code while the commands are
// written, which can change them or fail with a MOVED of another client. Call it
// before the command is written.
func sentName(cmd Cmder) string {
	args := cmd.Args()
	for _, arg := range args {
		switch arg.(type) {
		case time.Time, *time.Time:
			// Written without MarshalBinary.
		case encoding.BinaryMarshaler:
			return ""
		}
	}
	if len(args) == 0 {
		return ""
	}
	name, _ := args[0].(string)
	return internal.ToLower(name)
}

func repeatableInWatch(view *commandMetadataView, cmd Cmder) bool {
	// cmd.Name() selects the metadata, but it can differ from what is sent.
	if name := sentName(cmd); name == "" || name != cmd.Name() || cmd.NoRetry() {
		return false
	}
	switch cmd.Name() {
	case "watch", "unwatch":
		return true
	}
	meta, ok := routingLookupMeta(view, cmd)
	return ok && meta.readOnly
}

// canEndTx reports whether one of the queued commands can end the transaction.
// Redis then runs the commands after it at once, whatever EXEC returns.
func canEndTx(cmds []Cmder) bool {
	for _, cmd := range cmds {
		switch sentName(cmd) {
		case "", "discard", "exec", "reset":
			return true
		}
	}
	return false
}

// startTx is called before each attempt of a transaction.
func (s *txRedirectState) startTx() {
	s.mu.Lock()
	s.running++
	s.mu.Unlock()
}

// noteTx records one attempt of a transaction. cmds includes MULTI and EXEC.
func (s *txRedirectState) noteTx(cn *pool.Conn, cmds []Cmder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running--
	execErr := cmds[len(cmds)-1].rawErr()
	switch {
	case isMovedReply(execErr):
		// The slot moved after the commands were queued. EXEC ran nothing.
		s.seen = append(s.seen, txSeenRedirect{reply: execErr, moved: wrapServingEndpoint(cn, execErr)})
	case execErr != nil && IsExecAbortError(execErr):
		// EXEC ran nothing. Follow the redirect only if every rejected command
		// got MOVED or TRYAGAIN: another error is for the caller to handle.
		var seen []txSeenRedirect
		for _, cmd := range cmds[1 : len(cmds)-1] {
			err := cmd.rawErr()
			switch {
			case err == nil || IsExecAbortError(err) || proto.IsTryAgainError(err):
			case isMovedReply(err):
				moved := wrapServingEndpoint(cn, err)
				seen = append(seen, txSeenRedirect{reply: err, moved: moved}, txSeenRedirect{reply: execErr, moved: moved})
			default:
				return
			}
		}
		s.seen = append(s.seen, seen...)
	case execErr == TxFailedErr:
		// A watched key changed. EXEC ran nothing.
	default:
		s.notRepeatable = true
	}
}

// follow returns the MOVED to follow after the callback returned fnErr, or nil
// when fnErr must be returned to the caller. fnErr can wrap the error that the
// callback received, but not join it with other errors.
func (s *txRedirectState) follow(fnErr error, slot int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.notRepeatable || s.running > 0 {
		return nil
	}
	for _, r := range s.seen {
		// A redirect for another slot means that the callback uses a key outside
		// the watched slot. Moving to that node cannot help. Without a usable
		// address, the client would connect to localhost.
		parts := strings.Split(unwrapServingEndpoint(r.moved).Error(), " ")
		if len(parts) != 3 || parts[1] != strconv.Itoa(slot) {
			continue
		}
		if _, port, err := net.SplitHostPort(internal.GetAddr(parts[2])); err != nil || port == "" {
			continue
		}
		for err := fnErr; err != nil; err = errors.Unwrap(err) {
			if err == r.reply {
				return r.moved
			}
		}
	}
	return nil
}

func (c *Client) newTx() *Tx {
	dialPool, _ := c.connPool.(*pool.ConnPool)
	tx := Tx{
		baseClient: baseClient{
			fixedDialEndpoint:  c.fixedDialEndpoint,
			dialExhaustionPool: dialPool,
			opt:                c.cloneOpt(), // Clone options under optLock to avoid race with initConn
			rec:                c.rec,
			connPool:           c.baseClient.newStickyConnPool(),
			hooksMixin:         c.hooksMixin.clone(),
			pushProcessor:      c.pushProcessor, // Copy push processor from parent client
			onClose:            &onCloseHooks{},
			// Share the HIMPORT fieldset registry: the sticky pool borrows
			// connections from the parent client's pool, so fieldsets
			// prepared on them stay valid after the connections are
			// returned.
			himport: c.himport,
			// Carry the shared eviction hook (not csc: a sticky Tx must not serve
			// cached reads) so close/reinit hooks on a Watch-initialized conn still
			// evict from the parent cache.
			cscPoolHook: c.cscPoolHook,
			cscActive:   c.cscActive,
			cscPolicy:   c.cscPolicy,
			// Carry the parent's streaming-credentials manager so initConn can
			// create a credentials listener when Watch initializes a fresh
			// connection (issue #4154).
			streamingCredentialsManager: c.streamingCredentialsManager,
		},
	}
	// Tx reads are uncached but still OPTOUT-prefix when trackable; share the
	// parent's CommandMetadata overrides for custom read-only keyed commands.
	c.baseClient.shareCommandMetadata(&tx.baseClient)
	tx.init()
	return &tx
}

func (c *Tx) init() {
	c.cmdable = c.Process
	c.statefulCmdable = c.Process

	c.initHooks(hooks{
		dial:       c.baseClient.dial,
		process:    c.process,
		pipeline:   c.processPipeline,
		txPipeline: c.processTxPipeline,
	})
}

func (c *Tx) process(ctx context.Context, cmd Cmder) error {
	s := c.redirects
	if s == nil {
		return c.baseClient.process(ctx, cmd)
	}
	if !repeatableInWatch(c.metadataView(), cmd) {
		s.setNotRepeatable()
	}
	err := c.baseClient.process(ctx, cmd)
	s.noteReply(err)
	return err
}

// clearCmdsErr removes the errors of an earlier attempt or use, which commands
// without a reply of their own would keep.
func clearCmdsErr(cmds []Cmder) {
	for _, cmd := range cmds {
		cmd.SetErr(nil)
	}
}

func (c *Tx) processPipeline(ctx context.Context, cmds []Cmder) error {
	s := c.redirects
	if s == nil {
		return c.baseClient.processPipeline(ctx, cmds)
	}
	// Record every attempt: a later one replaces the errors of the commands.
	attempt := func(ctx context.Context, cn *pool.Conn, cmds []Cmder) (bool, error) {
		clearCmdsErr(cmds)
		view := c.metadataView()
		for _, cmd := range cmds {
			if !repeatableInWatch(view, cmd) {
				s.setNotRepeatable()
				break
			}
		}
		canRetry, err := c.pipelineProcessCmds(ctx, cn, cmds)
		for _, cmd := range cmds {
			s.noteReply(wrapServingEndpoint(cn, cmd.rawErr()))
		}
		return canRetry, err
	}
	if err := c.generalProcessPipeline(ctx, cmds, attempt, "PIPELINE", c.opt.MaxRetries); err != nil {
		return err
	}
	return cmdsFirstErr(cmds)
}

func (c *Tx) processTxPipeline(ctx context.Context, cmds []Cmder) error {
	s := c.redirects
	if s == nil {
		return c.baseClient.processTxPipeline(ctx, cmds)
	}
	attempt := func(ctx context.Context, cn *pool.Conn, cmds []Cmder) (bool, error) {
		clearCmdsErr(cmds)
		if canEndTx(cmds[1 : len(cmds)-1]) {
			s.setNotRepeatable()
		}
		s.startTx()
		canRetry, err := c.txPipelineProcessCmds(ctx, cn, cmds)
		s.noteTx(cn, cmds)
		return canRetry, err
	}
	if err := c.generalProcessPipeline(ctx, cmds, attempt, "MULTI", c.opt.MaxRetries); err != nil {
		return err
	}
	return cmdsFirstErr(cmds)
}

func (c *Tx) Process(ctx context.Context, cmd Cmder) error {
	err := c.processHook(ctx, cmd)
	// Same as Client.Process: keep the serving-endpoint wrapper off cmd.Err().
	cmd.SetErr(unwrapServingEndpoint(err))
	return err
}

// Watch prepares a transaction and marks the keys to be watched
// for conditional execution if there are any keys.
//
// The transaction is automatically closed when fn exits.
func (c *Client) Watch(ctx context.Context, fn func(*Tx) error, keys ...string) error {
	tx := c.newTx()
	defer tx.Close(ctx)
	if len(keys) > 0 {
		// Return the Process error, not cmd.Err(): it keeps the serving
		// endpoint that ClusterClient.Watch needs for a hostless redirect.
		if _, err := tx.watch(ctx, keys...); err != nil {
			return err
		}
	}
	return fn(tx)
}

// Close closes the transaction, releasing any open resources.
func (c *Tx) Close(ctx context.Context) error {
	// UNWATCH is only needed while a WATCH is still active. EXEC discards the
	// watched keys server-side on both commit and abort, so the common
	// WATCH/.../EXEC paths leave nothing to release and avoid the extra round
	// trip.
	if c.watchArmed {
		// Cleanup must not inherit the caller's cache intent.
		_ = c.Unwatch(cscUnmarkedContext(ctx)).Err()
		if c.watchArmed {
			// A refused or queued UNWATCH is a complete reply, but does not
			// prove that the connection is safe for another borrower. Remove
			// the pinned connection without replaying cleanup or changing the
			// callback's error. Get cannot dial here: WATCH already pinned it.
			if cn, err := c.connPool.Get(ctx); err == nil {
				c.connPool.Remove(ctx, cn, errors.New("redis: UNWATCH did not clear transaction state"))
			}
		}
	}
	return c.baseClient.Close()
}

// Watch marks the keys to be watched for conditional execution
// of a transaction.
func (c *Tx) Watch(ctx context.Context, keys ...string) *StatusCmd {
	cmd, _ := c.watch(ctx, keys...)
	return cmd
}

// watch is Watch that also returns the Process error, which (unlike cmd.Err())
// keeps the serving-endpoint wrapper.
func (c *Tx) watch(ctx context.Context, keys ...string) (*StatusCmd, error) {
	args := make([]interface{}, 1+len(keys))
	args[0] = "watch"
	for i, key := range keys {
		args[1+i] = key
	}
	cmd := NewStatusCmd(ctx, args...)
	err := c.Process(ctx, cmd)
	// A successful WATCH leaves keys watched on the connection that Close must
	// later release with UNWATCH.
	if cmd.Err() == nil {
		c.watchArmed = true
	}
	return cmd, err
}

// Unwatch flushes all the previously watched keys for a transaction.
func (c *Tx) Unwatch(ctx context.Context, keys ...string) *StatusCmd {
	args := make([]interface{}, 1+len(keys))
	args[0] = "unwatch"
	for i, key := range keys {
		args[1+i] = key
	}
	cmd := NewStatusCmd(ctx, args...)
	_ = c.Process(ctx, cmd)
	// The watched keys have been released, so Close need not UNWATCH again.
	if cmd.Err() == nil && cmd.Val() == "OK" {
		c.watchArmed = false
	}
	return cmd
}

// Pipeline creates a pipeline. Usually it is more convenient to use Pipelined.
func (c *Tx) Pipeline() Pipeliner {
	pipe := Pipeline{
		exec: func(ctx context.Context, cmds []Cmder) error {
			return c.processPipelineHook(ctx, cmds)
		},
	}
	pipe.init()
	return &pipe
}

// Pipelined executes commands queued in the fn outside of the transaction.
// Use TxPipelined if you need transactional behavior.
func (c *Tx) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.Pipeline().Pipelined(ctx, fn)
}

// TxPipelined executes commands queued in the fn in the transaction.
//
// When using WATCH, EXEC will execute commands only if the watched keys
// were not modified, allowing for a check-and-set mechanism.
//
// Exec always returns list of commands. If transaction fails
// TxFailedErr is returned. Otherwise Exec returns an error of the first
// failed command or nil.
func (c *Tx) TxPipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.TxPipeline().Pipelined(ctx, fn)
}

// TxPipeline creates a pipeline. Usually it is more convenient to use TxPipelined.
func (c *Tx) TxPipeline() Pipeliner {
	pipe := Pipeline{
		exec: func(ctx context.Context, cmds []Cmder) error {
			cmds = wrapMultiExec(ctx, cmds)
			err := c.processTxPipelineHook(ctx, cmds)
			// EXEC discards the watched keys server-side, so the watch is
			// cleared only when EXEC actually ran: a nil error (committed),
			// TxFailedErr (a watched key changed, EXEC returned nil), or an
			// EXECABORT error (a queued command was rejected, so EXEC discarded
			// the transaction). All three release the watched keys. Any other
			// error may be reported before EXEC executes (for example -LOADING on
			// the MULTI reply) or on a broken connection, so leave watchArmed set
			// and let Close send UNWATCH rather than risk leaving a watch on a
			// pooled connection.
			if err == nil || errors.Is(err, TxFailedErr) || IsExecAbortError(err) {
				c.watchArmed = false
			}
			return err
		},
	}
	pipe.init()
	return &pipe
}

func wrapMultiExec(ctx context.Context, cmds []Cmder) []Cmder {
	if len(cmds) == 0 {
		panic("not reached")
	}
	cmdsCopy := make([]Cmder, len(cmds)+2)
	cmdsCopy[0] = NewStatusCmd(ctx, "multi")
	copy(cmdsCopy[1:], cmds)
	cmdsCopy[len(cmdsCopy)-1] = NewSliceCmd(ctx, "exec")
	return cmdsCopy
}
