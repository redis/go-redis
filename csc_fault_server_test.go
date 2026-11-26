package redis

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

// cscFaultServer is an in-process RESP3 server for client-side caching tests.
// It keeps a key/value map and a per-key set of tracking conns, and follows
// the server rules of design section 4.7.1: a tracked read arms the conn after
// its reply, a modification appends one push per armed conn (after the
// writer's own reply) and clears the set, FLUSHDB sends a null push to every
// tracking conn at once (the writer's before its reply, as T-SRV-1 measured).
//
// Faults are gates the test opens explicitly:
//   - HoldRequests: a matching request is read but not executed; later
//     requests on that conn queue behind it.
//   - HoldReplies: a matching command executes, its reply and every later
//     frame on that conn are withheld.
//   - HoldPushes: invalidation pushes to matching conns are set aside; replies
//     keep flowing (a reorder fault).
//   - Override: a matching request gets a fixed reply and is not executed.
//   - DropConns: close matching conns.
//
// Executed returns a channel that closes when a matching command has been
// applied, so tests wait on events instead of sleeping.
type cscFaultServer struct {
	t    testing.TB
	ln   net.Listener
	addr string

	mu       sync.Mutex
	kv       map[string]string
	lists    map[string][]string
	armed    map[string]map[*faultConn]struct{}
	conns    []*faultConn
	holdReq  []faultGate
	holdRep  []faultGate
	holdPush func(*faultConn) bool
	override []faultOverride
	waiters  []faultWaiter
	execLog  []string

	wg sync.WaitGroup
}

// faultMatch selects a command on a conn.
type faultMatch func(fc *faultConn, args []string) bool

type faultGate struct {
	match faultMatch
	once  bool
}

type faultOverride struct {
	match faultMatch
	reply string
	once  bool
}

type faultWaiter struct {
	match faultMatch
	ch    chan struct{}
}

type faultFrame struct {
	push bool
	seq  uint64
	data []byte
}

type faultConn struct {
	s  *cscFaultServer
	id int
	nc net.Conn

	// Guarded by s.mu.
	tracked     bool
	trackMode   string // "", "optin", "optout"
	caching     string // CLIENT CACHING yes/no for the next command
	multi       [][]string
	inMulti     bool
	heldReqs    [][]string // requests read but not executed
	out         []faultFrame
	nextSeq     uint64
	holdSeq     uint64 // frames from this seq on are withheld; 0 = none
	asidePushes []faultFrame
	closed      bool
	cond        *sync.Cond
}

// onPipe reports whether the conn looks like a pipeline-pool conn: untracked
// (CSC off) or tracked in OPTIN mode. Valid only for clients whose own
// tracking mode is plain or OPTOUT, where main-pool conns never use OPTIN.
func (fc *faultConn) onPipe() bool { return !fc.tracked || fc.trackMode == "optin" }

func faultCmd(name string, key ...string) faultMatch {
	return func(_ *faultConn, args []string) bool {
		if !strings.EqualFold(args[0], name) {
			return false
		}
		return len(key) == 0 || len(args) > 1 && args[1] == key[0]
	}
}

// faultOnPipe and faultOnMain restrict m to pipeline-pool or main-pool conns
// (see faultConn.onPipe).
func faultOnPipe(m faultMatch) faultMatch {
	return func(fc *faultConn, args []string) bool { return fc.onPipe() && m(fc, args) }
}

func faultOnMain(m faultMatch) faultMatch {
	return func(fc *faultConn, args []string) bool { return !fc.onPipe() && m(fc, args) }
}

func newCSCFaultServer(t testing.TB) *cscFaultServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &cscFaultServer{
		t: t, ln: ln, addr: ln.Addr().String(),
		kv:    make(map[string]string),
		lists: make(map[string][]string),
		armed: make(map[string]map[*faultConn]struct{}),
	}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(s.close)
	return s
}

func (s *cscFaultServer) accept() {
	defer s.wg.Done()
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		fc := &faultConn{s: s, id: len(s.conns) + 1, nc: nc}
		fc.cond = sync.NewCond(&s.mu)
		s.conns = append(s.conns, fc)
		s.mu.Unlock()
		s.wg.Add(2)
		go fc.readLoop()
		go fc.writeLoop()
	}
}

func (s *cscFaultServer) close() {
	_ = s.ln.Close()
	s.mu.Lock()
	for _, fc := range s.conns {
		fc.closeLocked()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (fc *faultConn) closeLocked() {
	if fc.closed {
		return
	}
	fc.closed = true
	_ = fc.nc.Close()
	for _, set := range fc.s.armed {
		delete(set, fc)
	}
	fc.cond.Broadcast()
}

func (fc *faultConn) readLoop() {
	defer fc.s.wg.Done()
	rd := proto.NewReader(fc.nc)
	for {
		values, err := rd.ReadSlice()
		s := fc.s
		if err != nil {
			s.mu.Lock()
			fc.closeLocked()
			s.mu.Unlock()
			return
		}
		args := make([]string, len(values))
		for i, v := range values {
			args[i] = fmt.Sprint(v)
		}
		s.mu.Lock()
		if len(fc.heldReqs) > 0 || s.gateLocked(&s.holdReq, fc, args) {
			fc.heldReqs = append(fc.heldReqs, args)
		} else {
			s.handleLocked(fc, args)
		}
		s.mu.Unlock()
	}
}

func (fc *faultConn) writeLoop() {
	s := fc.s
	defer s.wg.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		for !fc.closed && (len(fc.out) == 0 || fc.holdSeq != 0 && fc.out[0].seq >= fc.holdSeq) {
			fc.cond.Wait()
		}
		if fc.closed {
			return
		}
		f := fc.out[0]
		fc.out = fc.out[1:]
		if f.push && s.holdPush != nil && s.holdPush(fc) {
			fc.asidePushes = append(fc.asidePushes, f)
			continue
		}
		s.mu.Unlock()
		_, err := fc.nc.Write(f.data)
		s.mu.Lock()
		if err != nil {
			fc.closeLocked()
			return
		}
	}
}

// gateLocked reports whether args matches a gate, consuming one-shot gates.
func (s *cscFaultServer) gateLocked(gates *[]faultGate, fc *faultConn, args []string) bool {
	for i, g := range *gates {
		if g.match(fc, args) {
			if g.once {
				*gates = append((*gates)[:i:i], (*gates)[i+1:]...)
			}
			return true
		}
	}
	return false
}

func (fc *faultConn) emitLocked(f faultFrame) {
	fc.nextSeq++
	f.seq = fc.nextSeq
	fc.out = append(fc.out, f)
	fc.cond.Broadcast()
}

func (s *cscFaultServer) handleLocked(fc *faultConn, args []string) {
	if fc.closed {
		return
	}
	for i, o := range s.override {
		if o.match(fc, args) {
			if o.once {
				s.override = append(s.override[:i:i], s.override[i+1:]...)
			}
			fc.emitLocked(faultFrame{data: []byte(o.reply)})
			return
		}
	}
	holdReply := s.gateLocked(&s.holdRep, fc, args)
	var selfPushes []faultFrame
	reply := s.execLocked(fc, args, &selfPushes)
	fc.emitLocked(faultFrame{data: []byte(reply)})
	if holdReply && fc.holdSeq == 0 {
		// This reply and every later frame on the conn wait.
		fc.holdSeq = fc.nextSeq
	}
	for _, p := range selfPushes {
		fc.emitLocked(p)
	}
	s.notifyLocked(fc, args)
}

func (s *cscFaultServer) notifyLocked(fc *faultConn, args []string) {
	s.execLog = append(s.execLog, fmt.Sprintf("%d:%s", fc.id, strings.Join(args, " ")))
	kept := s.waiters[:0]
	for _, w := range s.waiters {
		if w.match(fc, args) {
			close(w.ch)
			continue
		}
		kept = append(kept, w)
	}
	s.waiters = kept
}

func respBulk(v string) string { return "$" + strconv.Itoa(len(v)) + "\r\n" + v + "\r\n" }

func respPush(key string) []byte {
	return []byte(">2\r\n" + respBulk("invalidate") + "*1\r\n" + respBulk(key))
}

// invalidateLocked sends one push per armed conn for key and clears the set.
// The writer's own push is returned in self (it follows the reply).
func (s *cscFaultServer) invalidateLocked(writer *faultConn, key string, self *[]faultFrame) {
	for fc := range s.armed[key] {
		f := faultFrame{push: true, data: respPush(key)}
		if fc == writer {
			*self = append(*self, f)
			continue
		}
		fc.emitLocked(f)
	}
	delete(s.armed, key)
}

func (s *cscFaultServer) armLocked(fc *faultConn, keys ...string) {
	if !fc.tracked {
		return
	}
	switch fc.trackMode {
	case "optin":
		if fc.caching != "yes" {
			return
		}
	case "optout":
		if fc.caching == "no" {
			return
		}
	}
	for _, k := range keys {
		set := s.armed[k]
		if set == nil {
			set = make(map[*faultConn]struct{})
			s.armed[k] = set
		}
		set[fc] = struct{}{}
	}
}

func (s *cscFaultServer) execLocked(fc *faultConn, args []string, self *[]faultFrame) string {
	name := strings.ToLower(args[0])
	if fc.inMulti && name != "exec" && name != "discard" {
		fc.multi = append(fc.multi, args)
		return "+QUEUED\r\n"
	}
	if name != "client" {
		defer func() { fc.caching = "" }()
	}
	switch name {
	case "hello":
		return "%1\r\n" + respBulk("proto") + ":3\r\n"
	case "ping":
		return "+PONG\r\n"
	case "client":
		sub := ""
		if len(args) > 1 {
			sub = strings.ToLower(args[1])
		}
		switch sub {
		case "tracking":
			on := len(args) > 2 && strings.EqualFold(args[2], "on")
			fc.tracked = on
			fc.trackMode = ""
			for _, a := range args[3:] {
				switch strings.ToLower(a) {
				case "optin":
					fc.trackMode = "optin"
				case "optout":
					fc.trackMode = "optout"
				}
			}
		case "caching":
			// As Redis: YES only in OPTIN mode, NO only in OPTOUT mode.
			v := ""
			if len(args) > 2 {
				v = strings.ToLower(args[2])
			}
			switch {
			case !fc.tracked || fc.trackMode == "":
				return "-ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled\r\n"
			case v == "yes" && fc.trackMode != "optin":
				return "-ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.\r\n"
			case v == "no" && fc.trackMode != "optout":
				return "-ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.\r\n"
			}
			fc.caching = v
		case "id":
			return ":" + strconv.Itoa(fc.id) + "\r\n"
		}
		return "+OK\r\n"
	case "get":
		v, ok := s.kv[args[1]]
		s.armLocked(fc, args[1])
		if !ok {
			return "_\r\n"
		}
		return respBulk(v)
	case "mget":
		out := "*" + strconv.Itoa(len(args)-1) + "\r\n"
		for _, k := range args[1:] {
			if v, ok := s.kv[k]; ok {
				out += respBulk(v)
			} else {
				out += "_\r\n"
			}
		}
		s.armLocked(fc, args[1:]...)
		return out
	case "set":
		s.kv[args[1]] = args[2]
		s.invalidateLocked(fc, args[1], self)
		return "+OK\r\n"
	case "mset":
		for i := 1; i+1 < len(args); i += 2 {
			s.kv[args[i]] = args[i+1]
			s.invalidateLocked(fc, args[i], self)
		}
		return "+OK\r\n"
	case "incr":
		n, _ := strconv.Atoi(s.kv[args[1]])
		n++
		s.kv[args[1]] = strconv.Itoa(n)
		s.invalidateLocked(fc, args[1], self)
		return ":" + strconv.Itoa(n) + "\r\n"
	case "del":
		n := 0
		for _, k := range args[1:] {
			if _, ok := s.kv[k]; ok {
				delete(s.kv, k)
				n++
			}
			if _, ok := s.lists[k]; ok {
				delete(s.lists, k)
				n++
			}
			s.invalidateLocked(fc, k, self)
		}
		return ":" + strconv.Itoa(n) + "\r\n"
	case "rpush":
		s.lists[args[1]] = append(s.lists[args[1]], args[2:]...)
		s.invalidateLocked(fc, args[1], self)
		return ":" + strconv.Itoa(len(s.lists[args[1]])) + "\r\n"
	case "lrange": // whole list only (LRANGE k 0 -1)
		l := s.lists[args[1]]
		s.armLocked(fc, args[1])
		out := "*" + strconv.Itoa(len(l)) + "\r\n"
		for _, v := range l {
			out += respBulk(v)
		}
		return out
	case "flushdb", "flushall":
		s.kv = make(map[string]string)
		s.lists = make(map[string][]string)
		s.armed = make(map[string]map[*faultConn]struct{})
		null := []byte(">2\r\n" + respBulk("invalidate") + "_\r\n")
		// Redis sends the flush push to every tracking conn at once; the
		// writer's push precedes its own reply (T-SRV-1 flushdb).
		for _, c := range s.conns {
			if c.tracked && !c.closed {
				c.emitLocked(faultFrame{push: true, data: null})
			}
		}
		return "+OK\r\n"
	case "eval", "evalsha", "fcall":
		return "_\r\n"
	case "multi":
		fc.inMulti = true
		fc.multi = nil
		return "+OK\r\n"
	case "discard":
		fc.inMulti = false
		fc.multi = nil
		return "+OK\r\n"
	case "exec":
		queued := fc.multi
		fc.inMulti, fc.multi = false, nil
		out := "*" + strconv.Itoa(len(queued)) + "\r\n"
		for _, q := range queued {
			out += s.execLocked(fc, q, self)
		}
		return out
	case "command":
		return "*0\r\n"
	default:
		return "+OK\r\n"
	}
}

// HoldRequests holds matching requests (and the rest of that conn's input).
func (s *cscFaultServer) HoldRequests(m faultMatch, once bool) {
	s.mu.Lock()
	s.holdReq = append(s.holdReq, faultGate{match: m, once: once})
	s.mu.Unlock()
}

// ReleaseRequests drops every request gate and executes held requests.
func (s *cscFaultServer) ReleaseRequests() {
	s.mu.Lock()
	s.holdReq = nil
	for _, fc := range s.conns {
		reqs := fc.heldReqs
		fc.heldReqs = nil
		for _, args := range reqs {
			s.handleLocked(fc, args)
		}
	}
	s.mu.Unlock()
}

// HoldReplies withholds the reply of matching commands and every later frame
// on that conn.
func (s *cscFaultServer) HoldReplies(m faultMatch, once bool) {
	s.mu.Lock()
	s.holdRep = append(s.holdRep, faultGate{match: m, once: once})
	s.mu.Unlock()
}

// ReleaseReplies drops every reply gate and lets held frames go.
func (s *cscFaultServer) ReleaseReplies() {
	s.mu.Lock()
	s.holdRep = nil
	for _, fc := range s.conns {
		fc.holdSeq = 0
		fc.cond.Broadcast()
	}
	s.mu.Unlock()
}

// HoldPushes sets aside invalidation pushes for matching conns.
func (s *cscFaultServer) HoldPushes(m func(*faultConn) bool) {
	s.mu.Lock()
	s.holdPush = m
	s.mu.Unlock()
}

// ReleasePushes writes the pushes set aside.
func (s *cscFaultServer) ReleasePushes() {
	s.mu.Lock()
	s.holdPush = nil
	for _, fc := range s.conns {
		fc.out = append(fc.out, fc.asidePushes...)
		fc.asidePushes = nil
		fc.cond.Broadcast()
	}
	s.mu.Unlock()
}

// Override replies to matching requests with reply and does not execute them.
func (s *cscFaultServer) Override(m faultMatch, reply string, once bool) {
	s.mu.Lock()
	s.override = append(s.override, faultOverride{match: m, reply: reply, once: once})
	s.mu.Unlock()
}

// DropConns closes conns for which m returns true and returns their count.
func (s *cscFaultServer) DropConns(m func(*faultConn) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, fc := range s.conns {
		if !fc.closed && m(fc) {
			fc.closeLocked()
			n++
		}
	}
	return n
}

// Executed returns a channel closed when a matching command has been applied.
func (s *cscFaultServer) Executed(m faultMatch) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan struct{})
	s.waiters = append(s.waiters, faultWaiter{match: m, ch: ch})
	return ch
}

// HeldRequests reports how many requests are held on any conn.
func (s *cscFaultServer) HeldRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, fc := range s.conns {
		n += len(fc.heldReqs)
	}
	return n
}

// Armed returns the ids of conns the server tracks key for.
func (s *cscFaultServer) Armed(key string) []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []int
	for fc := range s.armed[key] {
		ids = append(ids, fc.id)
	}
	return ids
}

// ArmConn makes the server track key for conn id, as if that conn had read
// it in tracking mode.
func (s *cscFaultServer) ArmConn(id int, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, fc := range s.conns {
		if fc.id == id && !fc.closed {
			set := s.armed[key]
			if set == nil {
				set = make(map[*faultConn]struct{})
				s.armed[key] = set
			}
			set[fc] = struct{}{}
		}
	}
}

// TrackModes returns the tracking mode of every open conn by id: "" when
// untracked, else "plain", "optin" or "optout".
func (s *cscFaultServer) TrackModes() map[int]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int]string)
	for _, fc := range s.conns {
		if fc.closed {
			continue
		}
		switch {
		case !fc.tracked:
			out[fc.id] = ""
		case fc.trackMode == "":
			out[fc.id] = "plain"
		default:
			out[fc.id] = fc.trackMode
		}
	}
	return out
}

// CountOn returns how many commands whose first words match words (case
// insensitive) conn id has executed.
func (s *cscFaultServer) CountOn(id int, words ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := strconv.Itoa(id) + ":"
	n := 0
	for _, e := range s.execLog {
		cmd, ok := strings.CutPrefix(e, prefix)
		if !ok {
			continue
		}
		f := strings.Fields(cmd)
		if len(f) < len(words) {
			continue
		}
		match := true
		for i, w := range words {
			if !strings.EqualFold(f[i], w) {
				match = false
				break
			}
		}
		if match {
			n++
		}
	}
	return n
}

// Value returns the server's current value of key.
func (s *cscFaultServer) Value(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.kv[key]
	return v, ok
}

// Count returns how many times a command matching m was applied.
func (s *cscFaultServer) Count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.execLog {
		_, cmd, _ := strings.Cut(e, ":")
		if f := strings.Fields(cmd); len(f) > 0 && strings.EqualFold(f[0], name) {
			n++
		}
	}
	return n
}

func waitClosed(t testing.TB, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}
