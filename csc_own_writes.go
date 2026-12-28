package redis

import "context"

// cscOwnWrites keeps the caches of a cluster or MultiDB autopipeliner correct
// for writes that do not run on the pipe they were submitted to: diverted
// commands, redirects, reroutes, pipelines and transactions. Such a write can
// run on any node, so no single write barrier covers it.
//
// evict runs after the write and before its caller is woken. It removes stored
// entries and fetches in progress, so a value read before the write is neither
// served nor stored afterwards. If the write's outcome is unknown (a timeout, a
// lost connection), the server may still apply it later: the keys then stay
// uncacheable for the write barrier's hold, as for a write on the pipe.
type cscOwnWrites struct {
	// Exactly one is set.
	cluster *ClusterClient
	mdb     *multidbCore
}

// newClusterCSCOwnWrites returns nil when cc cannot have a client-side cache.
func newClusterCSCOwnWrites(cc *ClusterClient) *cscOwnWrites {
	if !cc.captureCacheIntent {
		return nil
	}
	return &cscOwnWrites{cluster: cc}
}

// appendCSCClients appends the clients of cc's nodes that have a cache.
func (c *ClusterClient) appendCSCClients(dst []*Client) []*Client {
	if !c.captureCacheIntent {
		return dst
	}
	c.nodes.mu.RLock()
	defer c.nodes.mu.RUnlock()
	for _, node := range c.nodes.nodes {
		if node.Client.csc != nil {
			dst = append(dst, node.Client)
		}
	}
	return dst
}

// appendCSCClients appends the clients of all members that have a cache.
func (c *multidbCore) appendCSCClients(dst []*Client) []*Client {
	c.dbMu.RLock()
	defer c.dbMu.RUnlock()
	for _, db := range c.dbs {
		dst = db.appendCSCClients(dst)
	}
	return dst
}

func (db *multidbDatabase) appendCSCClients(dst []*Client) []*Client {
	switch {
	case db.c != nil && db.c.csc != nil:
		return append(dst, db.c)
	case db.cc != nil:
		return db.cc.appendCSCClients(dst)
	default:
		return dst
	}
}

// evict removes every key cmds may have written from all caches. A write with
// unknown keys (a script, FLUSHALL) flushes them. err is the error of the whole
// execution, if any; the commands' own errors count too.
func (w *cscOwnWrites) evict(err error, cmds ...Cmder) {
	if w == nil {
		return
	}
	outcome := cscBatchOutcome(err, cmds)
	// Stack buffers: this runs for every command that leaves the pipe.
	var (
		clientBuf [16]*Client
		keyBuf    [cscBarrierInline]string
		clients   []*Client
		view      *commandMetadataView
		flush     bool
	)
	if w.cluster != nil {
		clients = w.cluster.appendCSCClients(clientBuf[:0])
	} else {
		clients = w.mdb.appendCSCClients(clientBuf[:0])
	}
	keys := keyBuf[:0]
	for _, c := range clients {
		if v := c.metadataView(); v != view {
			view, keys, flush = v, keys[:0], false
			for _, cmd := range cmds {
				if cmd == nil {
					continue
				}
				var class cscWriteClass
				if keys, class = cscWriteKeys(view, cmd, keys); class == cscWriteGlobal {
					flush = true
					break
				}
			}
		}
		if outcome != nil && (flush || len(keys) > 0) {
			if lc, ok := c.csc.(*LocalCache); ok {
				hold := cscWriteHold(c.opt)
				if flush {
					lc.writeBeginGlobal(hold).settle(outcome)
				} else {
					lc.writeBegin(c.cscKeyPrefix, keys, hold).settle(outcome)
				}
				continue
			}
		}
		if flush {
			c.csc.Flush()
			continue
		}
		for _, key := range keys {
			c.cscEvictKey(key)
		}
	}
}

// cscEvictRedirected removes the keys of a read that this node answered with a
// redirect: it no longer owns them.
func (c *baseClient) cscEvictRedirected(cmd Cmder) {
	meta, ok := cscEligibleMeta(c.metadataView(), cmd)
	if !ok {
		return
	}
	first, step, count := cscRedisKeyLayout(meta, cmd)
	for i, pos := 0, first; i < count; i, pos = i+1, pos+step {
		if key, ok := keyArg(cmd, pos); ok {
			c.cscEvictKey(key)
		}
	}
}

func (c *baseClient) cscEvictKey(key string) {
	lc, ok := c.csc.(*LocalCache)
	if !ok {
		c.csc.DeleteByRedisKey(cscNamespacedKey(c.cscKeyPrefix, key))
		return
	}
	if lc.barrier.presence(lc.barrier.hashKey(c.cscKeyPrefix, key)).Load() != 0 {
		lc.deleteRedisKeyForWrite([]byte(cscNamespacedKey(c.cscKeyPrefix, key)))
	}
}

// wrapReroute evicts the rerouted commands' written keys after exec.
func (w *cscOwnWrites) wrapReroute(exec func(context.Context, []Cmder, int) error) func(context.Context, []Cmder, int) error {
	if w == nil {
		return exec
	}
	return func(ctx context.Context, cmds []Cmder, maxRetries int) (err error) {
		defer func() { w.evict(err, cmds...) }()
		return exec(ctx, cmds, maxRetries)
	}
}

// cscOwnWritesHook evicts the keys written by a Tx opened by
// AutoPipeliner.Watch.
type cscOwnWritesHook struct{ w *cscOwnWrites }

func (h cscOwnWritesHook) DialHook(next DialHook) DialHook { return next }

func (h cscOwnWritesHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) (err error) {
		defer func() { h.w.evict(err, cmd) }()
		return next(ctx, cmd)
	}
}

func (h cscOwnWritesHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return func(ctx context.Context, cmds []Cmder) (err error) {
		defer func() { h.w.evict(err, cmds...) }()
		return next(ctx, cmds)
	}
}
