// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package raft implements the Raft consensus algorithm from scratch:
// persistent term and log, randomized pre-vote elections, log replication
// with conflict backtracking, snapshot installation, single-server
// membership changes with catch-up, and quorum-confirmed read indexes.
package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/raftpb"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// State is the node's role.
type State int32

const (
	Follower State = iota
	Candidate
	Leader
)

// String implements fmt.Stringer.
func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// Errors returned by the public API.
var (
	ErrNotLeader       = errors.New("raft: not the leader")
	ErrStopped         = errors.New("raft: node is stopped")
	ErrProposalDropped = errors.New("raft: proposal dropped before it was applied")
	ErrLeadershipLost  = errors.New("raft: leadership lost before the entry was applied")
	ErrPendingConf     = errors.New("raft: another configuration change is still pending")
	ErrCatchUpFailed   = errors.New("raft: peer failed to catch up")
	ErrNoLeader        = errors.New("raft: no leader is known")
	ErrSnapshotUnavail = errors.New("raft: no snapshot available")
)

// Config wires a node to its storage, transport, and state machine.
type Config struct {
	// ID is this node's cluster-unique identifier.
	ID uint64
	// Peers maps every initial voter ID to its reachable address,
	// including this node.
	Peers map[uint64]string
	// ElectionTicks is the base election timeout in ticks. The real
	// timeout is drawn uniformly from [ElectionTicks, 2*ElectionTicks).
	ElectionTicks int
	// HeartbeatTicks is the heartbeat interval in ticks.
	HeartbeatTicks int
	// TickInterval is the duration of one tick.
	TickInterval time.Duration
	// MaxEntriesPerMsg caps how many entries one AppendEntries carries.
	MaxEntriesPerMsg int
	// SnapshotChunkSize caps one InstallSnapshot message payload.
	SnapshotChunkSize int
	// Storage is the WAL that holds the term, vote, and log.
	Storage *wal.Log
	// SnapDir holds snapshot files.
	SnapDir string
	// Send delivers a message. It must not block for long.
	Send func(raftpb.Message)
	// SetPeer registers a peer address so catch-up replication can
	// reach a node that is not yet in the log.
	SetPeer func(id uint64, addr string)
	// RemovePeer drops a peer address after a failed catch-up.
	RemovePeer func(id uint64)
	// CreateSnapshot writes the state machine at the given index.
	CreateSnapshot func(index, term uint64, w io.Writer) error
	// RestoreSnapshot replaces the state machine with a snapshot.
	RestoreSnapshot func(index, term uint64, r io.Reader) error
	// Apply delivers one committed entry to the state machine. It runs
	// on the apply goroutine, never on the run loop.
	Apply func(entries []raftpb.Entry)
	// OnConfigChange reports the membership after a change is applied.
	OnConfigChange func(voters, learners map[uint64]string)
	// Logger receives internal events. Nil means discard.
	Logger *slog.Logger
	// Seed drives election timeout randomization. Zero uses the clock.
	Seed int64
}

func (c *Config) defaults() {
	if c.ElectionTicks <= 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks <= 0 {
		c.HeartbeatTicks = 1
	}
	if c.TickInterval <= 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.MaxEntriesPerMsg <= 0 {
		c.MaxEntriesPerMsg = 1024
	}
	if c.SnapshotChunkSize <= 0 {
		c.SnapshotChunkSize = 256 << 10
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// Sender is the subset of the transport the node needs.
type Sender interface {
	Send(raftpb.Message)
}

type proposal struct {
	data []byte
	resp chan proposalResult
}

type proposalResult struct {
	index uint64
	term  uint64
	// done is signaled when the entry is applied or dropped. The run loop
	// registers it before replying so the apply loop can never outrun it.
	done chan error
	err  error
}

type readRequest struct {
	from uint64
	resp chan readResult
}

type readResult struct {
	index uint64
	err   error
}

type confRequest struct {
	cc   raftpb.ConfChange
	resp chan error
}

type catchUp struct {
	cc        raftpb.ConfChange
	resp      chan error
	target    uint64
	startTick int64
}

type waiter struct {
	index uint64
	term  uint64
	ch    chan error
}

// waitList holds callers waiting for their proposal to be applied. Both
// the run loop and the apply goroutine touch it, so it has its own lock.
type waitList struct {
	mu sync.Mutex
	ws []waiter
}

func (l *waitList) add(w waiter) {
	l.mu.Lock()
	l.ws = append(l.ws, w)
	l.mu.Unlock()
}

func (l *waitList) remove(w waiter) {
	l.mu.Lock()
	for i := range l.ws {
		if l.ws[i].ch == w.ch {
			l.ws = append(l.ws[:i], l.ws[i+1:]...)
			break
		}
	}
	l.mu.Unlock()
}

// resolve completes every waiter at index whose term still matches.
func (l *waitList) resolve(index, term uint64) {
	l.mu.Lock()
	kept := l.ws[:0]
	for _, w := range l.ws {
		switch {
		case w.index < index:
			w.ch <- ErrProposalDropped
		case w.index == index && w.term == term:
			w.ch <- nil
		case w.index == index:
			w.ch <- ErrProposalDropped
		default:
			kept = append(kept, w)
		}
	}
	l.ws = kept
	l.mu.Unlock()
}

func (l *waitList) resolveUpTo(index uint64) {
	l.mu.Lock()
	kept := l.ws[:0]
	for _, w := range l.ws {
		if w.index <= index {
			w.ch <- nil
		} else {
			kept = append(kept, w)
		}
	}
	l.ws = kept
	l.mu.Unlock()
}

// dropFrom fails every waiter at or above index.
func (l *waitList) dropFrom(index uint64, err error) {
	l.mu.Lock()
	kept := l.ws[:0]
	for _, w := range l.ws {
		if w.index >= index {
			w.ch <- err
		} else {
			kept = append(kept, w)
		}
	}
	l.ws = kept
	l.mu.Unlock()
}

func (l *waitList) dropAll(err error) {
	l.mu.Lock()
	for _, w := range l.ws {
		w.ch <- err
	}
	l.ws = nil
	l.mu.Unlock()
}

// broadcast is a closed-channel pattern for applied-index waiters.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{}
}

func newBroadcast() *broadcast {
	return &broadcast{ch: make(chan struct{})}
}

func (b *broadcast) waitCh() chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ch
}

func (b *broadcast) close() {
	b.mu.Lock()
	close(b.ch)
	b.ch = make(chan struct{})
	b.mu.Unlock()
}

// applyQueue is an unbounded entry queue. The run loop must never block on
// the apply goroutine, or a snapshot request from the apply side could
// deadlock the loop.
type applyQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	buf    []raftpb.Entry
	closed bool
}

func newApplyQueue() *applyQueue {
	q := &applyQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *applyQueue) push(ents []raftpb.Entry) {
	q.mu.Lock()
	q.buf = append(q.buf, ents...)
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *applyQueue) pop() ([]raftpb.Entry, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.buf) == 0 && !q.closed {
		q.cond.Wait()
	}
	if len(q.buf) == 0 {
		return nil, false
	}
	out := q.buf
	q.buf = nil
	return out, true
}

func (q *applyQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

// Node is a single Raft participant. All mutable state is owned by the run
// goroutine; other goroutines communicate through channels.
type Node struct {
	cfg Config
	id  uint64
	rng *rand.Rand

	term   uint64
	vote   uint64
	state  State
	lead   uint64
	log    *raftLog
	conf   *clusterConfig
	logger *slog.Logger

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int
	tickCount        int64

	nextIndex   map[uint64]uint64
	matchIndex  map[uint64]uint64
	lastAckTick map[uint64]int64
	snapOffset  map[uint64]uint64
	snapBusy    map[uint64]bool

	votes   map[uint64]bool
	preVote bool

	catchUps     map[uint64]*catchUp
	pendingReads []readRequest
	readInflight []readRequest
	readWaiters  []readRequest

	snapTmp       *os.File
	snapTmpIndex  uint64
	snapTmpTerm   uint64
	snapTmpOffset uint64

	proposeCh chan proposal
	readCh    chan readRequest
	confCh    chan confRequest
	compactCh chan chan error
	msgCh     chan raftpb.Message
	stopCh    chan struct{}
	doneCh    chan struct{}
	ticker    *time.Ticker

	applyQ     *applyQueue
	applyDone  chan struct{}
	appliedAt  atomic.Uint64
	appliedBan *broadcast
	waiters    waitList

	confWaitersMu sync.Mutex
	confWaiters   map[uint64]chan error

	msgs    []raftpb.Message
	started atomic.Bool
	stopped atomic.Bool

	// Atomic mirrors of run-loop state for lock-free external readers.
	termA  atomic.Uint64
	stateA atomic.Int32
	leadA  atomic.Uint64
	// leadSeenA is when the current leader last reached this node.
	leadSeenA atomic.Int64
}

// New builds a node from persisted state. The caller restores any snapshot
// with Restore before Start.
func New(cfg Config) (*Node, error) {
	cfg.defaults()
	if cfg.ID == 0 {
		return nil, errors.New("raft: node ID must not be zero")
	}
	if cfg.Storage == nil {
		return nil, errors.New("raft: storage is required")
	}
	if cfg.SnapDir == "" {
		cfg.SnapDir = filepath.Join(cfg.Storage.Dir(), "..", "snap")
	}
	l, err := loadRaftLog(cfg.Storage)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:         cfg,
		id:          cfg.ID,
		logger:      cfg.Logger,
		log:         l,
		conf:        newClusterConfig(cfg.Peers),
		term:        l.hs.Term,
		vote:        l.hs.Vote,
		lead:        0,
		state:       Follower,
		nextIndex:   map[uint64]uint64{},
		matchIndex:  map[uint64]uint64{},
		lastAckTick: map[uint64]int64{},
		snapOffset:  map[uint64]uint64{},
		snapBusy:    map[uint64]bool{},
		catchUps:    map[uint64]*catchUp{},
		confWaiters: map[uint64]chan error{},

		proposeCh:  make(chan proposal, 64),
		readCh:     make(chan readRequest, 64),
		confCh:     make(chan confRequest),
		compactCh:  make(chan chan error),
		msgCh:      make(chan raftpb.Message, 256),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		applyQ:     newApplyQueue(),
		applyDone:  make(chan struct{}),
		appliedBan: newBroadcast(),
	}
	n.conf.rebuild(cfg.Peers, l.snapConf, l.entries, l.snapIndex)
	n.appliedAt.Store(l.snapIndex)
	n.termA.Store(n.term)
	n.stateA.Store(int32(Follower))
	seed := cfg.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	n.rng = rand.New(rand.NewSource(seed))
	n.electionTimeout = n.randomTimeout()
	return n, nil
}

// Restore applies the snapshot named by the WAL, if any. Call it before
// Start so the state machine is at the log's snapshot index when replay
// begins.
func (n *Node) Restore() error {
	if n.log.snapIndex == 0 || n.cfg.RestoreSnapshot == nil {
		return nil
	}
	f, err := os.Open(n.snapshotPath(n.log.snapIndex, n.log.snapTerm))
	if err != nil {
		return fmt.Errorf("raft: open snapshot: %w", err)
	}
	defer f.Close()
	if err := n.cfg.RestoreSnapshot(n.log.snapIndex, n.log.snapTerm, f); err != nil {
		return fmt.Errorf("raft: restore snapshot: %w", err)
	}
	n.logger.Info("restored snapshot", "index", n.log.snapIndex, "term", n.log.snapTerm)
	return nil
}

// Start launches the run and apply goroutines.
func (n *Node) Start() {
	if !n.started.CompareAndSwap(false, true) {
		return
	}
	n.ticker = time.NewTicker(n.cfg.TickInterval)
	go n.applyLoop()
	go n.run()
}

// Stop halts the node and releases every waiter.
func (n *Node) Stop() {
	if !n.started.Load() || !n.stopped.CompareAndSwap(false, true) {
		return
	}
	close(n.stopCh)
	n.ticker.Stop()
	<-n.doneCh
	n.applyQ.close()
	<-n.applyDone
	n.waiters.dropAll(ErrStopped)
	n.failConfWaiters(ErrStopped)
}

// ID returns the node's cluster ID.
func (n *Node) ID() uint64 { return n.id }

// Term returns the current term.
func (n *Node) Term() uint64 { return n.termA.Load() }

// State returns the current role.
func (n *Node) State() State { return State(n.stateA.Load()) }

// Leader returns the known leader ID, or zero.
func (n *Node) Leader() uint64 { return n.leadA.Load() }

// AppliedIndex returns the highest applied entry index.
func (n *Node) AppliedIndex() uint64 { return n.appliedAt.Load() }

// CommitIndex returns the highest committed entry index.
func (n *Node) CommitIndex() uint64 { return n.log.committedA.Load() }

// LastIndex returns the highest entry index in the log.
func (n *Node) LastIndex() uint64 { return n.log.lastIndexA.Load() }

// SnapshotIndex returns the snapshot's index, or zero.
func (n *Node) SnapshotIndex() uint64 { return n.log.snapIndexA.Load() }

// Config returns the current membership.
func (n *Node) Config() (voters, learners map[uint64]string) { return n.conf.clone() }

// IsLeader reports whether this node believes it is the leader.
func (n *Node) IsLeader() bool { return n.State() == Leader }

// LogBytes returns the WAL size in bytes.
func (n *Node) LogBytes() int64 { return n.cfg.Storage.Size() }

// ElectionTimeout returns the base election timeout, which is also the
// window within which a leader is expected to be heard from.
func (n *Node) ElectionTimeout() time.Duration {
	return time.Duration(n.cfg.ElectionTicks) * n.cfg.TickInterval
}

// LeaderAge is how long ago the current leader last sent this node an
// AppendEntries or snapshot. It is large when no leader is known, so a
// caller can treat "stale" and "unknown" alike or tell them apart with
// Leader.
func (n *Node) LeaderAge() time.Duration {
	if n.leadA.Load() == 0 {
		return time.Duration(1) << 62
	}
	seen := n.leadSeenA.Load()
	if seen == 0 {
		return time.Duration(1) << 62
	}
	return time.Since(time.Unix(0, seen))
}

func (n *Node) noteLeaderContact() {
	n.leadSeenA.Store(time.Now().UnixNano())
}

// Step delivers a message from the transport. It blocks if the run loop is
// busy, which applies backpressure instead of dropping protocol messages.
func (n *Node) Step(m raftpb.Message) {
	if n.stopped.Load() {
		return
	}
	select {
	case n.msgCh <- m:
	case <-n.stopCh:
	}
}

// Propose replicates data and waits until the entry is applied.
func (n *Node) Propose(ctx context.Context, data []byte) (uint64, error) {
	p := proposal{data: data, resp: make(chan proposalResult, 1)}
	select {
	case n.proposeCh <- p:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopCh:
		return 0, ErrStopped
	}
	var pr proposalResult
	select {
	case pr = <-p.resp:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopCh:
		return 0, ErrStopped
	}
	if pr.err != nil {
		return 0, pr.err
	}
	w := waiter{index: pr.index, term: pr.term, ch: pr.done}
	select {
	case err := <-pr.done:
		if err != nil {
			return 0, err
		}
		return pr.index, nil
	case <-ctx.Done():
		n.waiters.remove(w)
		return 0, ctx.Err()
	case <-n.stopCh:
		n.waiters.remove(w)
		return 0, ErrStopped
	}
}

// ReadIndex returns the index a local read must be applied to before it is
// linearizable. Followers forward the request to the leader.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	r := readRequest{resp: make(chan readResult, 1)}
	select {
	case n.readCh <- r:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopCh:
		return 0, ErrStopped
	}
	select {
	case res := <-r.resp:
		return res.index, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopCh:
		return 0, ErrStopped
	}
}

// WaitApplied blocks until the state machine has applied index.
func (n *Node) WaitApplied(ctx context.Context, index uint64) error {
	for {
		if n.appliedAt.Load() >= index {
			return nil
		}
		ch := n.appliedBan.waitCh()
		if n.appliedAt.Load() >= index {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return ErrStopped
		}
	}
}

// Compact writes a snapshot at the applied index and truncates the log.
func (n *Node) Compact() error {
	resp := make(chan error, 1)
	select {
	case n.compactCh <- resp:
	case <-n.stopCh:
		return ErrStopped
	}
	select {
	case err := <-resp:
		return err
	case <-n.stopCh:
		return ErrStopped
	}
}

// AddPeer catches a new node up and then adds it as a voter.
func (n *Node) AddPeer(ctx context.Context, id uint64, addr string) error {
	return n.requestConf(ctx, raftpb.ConfChange{Type: raftpb.ConfAddNode, NodeID: id, Address: addr})
}

// RemovePeer removes a voter.
func (n *Node) RemovePeer(ctx context.Context, id uint64) error {
	return n.requestConf(ctx, raftpb.ConfChange{Type: raftpb.ConfRemoveNode, NodeID: id})
}

func (n *Node) requestConf(ctx context.Context, cc raftpb.ConfChange) error {
	resp := make(chan error, 1)
	select {
	case n.confCh <- confRequest{cc: cc, resp: resp}:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return ErrStopped
	}
	select {
	case err := <-resp:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return ErrStopped
	}
}

// Step-down helpers used by tests and by INFO.
func (n *Node) randomTimeout() int {
	return n.cfg.ElectionTicks + n.rng.Intn(n.cfg.ElectionTicks)
}

func (n *Node) run() {
	defer close(n.doneCh)
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.ticker.C:
			n.tick()
		case m := <-n.msgCh:
			n.step(m)
		case p := <-n.proposeCh:
			n.handlePropose(p)
			n.drainProposals()
			n.broadcastAppend()
		case r := <-n.readCh:
			n.handleRead(r)
		case c := <-n.confCh:
			n.handleConf(c)
		case resp := <-n.compactCh:
			n.handleCompact(resp)
		}
		n.flush()
	}
}

func (n *Node) drainProposals() {
	for {
		select {
		case p := <-n.proposeCh:
			n.handlePropose(p)
		default:
			return
		}
	}
}

// flush persists dirty hardstate before any message leaves the node, then
// hands the outbox to the transport and queues newly committed entries.
func (n *Node) flush() {
	if err := n.log.persistHardState(); err != nil {
		n.logger.Error("persist hardstate", "err", err)
	}
	if len(n.msgs) > 0 && n.cfg.Send != nil {
		for i := range n.msgs {
			n.cfg.Send(n.msgs[i])
		}
	}
	n.msgs = n.msgs[:0]
	n.applyReady()
}

func (n *Node) applyReady() {
	ents := n.log.readyEntries()
	if len(ents) == 0 {
		return
	}
	cp := make([]raftpb.Entry, len(ents))
	copy(cp, ents)
	n.log.queued = cp[len(cp)-1].Index
	n.applyQ.push(cp)
}

func (n *Node) applyLoop() {
	defer close(n.applyDone)
	for {
		ents, ok := n.applyQ.pop()
		if !ok {
			return
		}
		for i := range ents {
			e := ents[i]
			if e.Index <= n.appliedAt.Load() {
				continue
			}
			if e.Type == raftpb.EntryConfChange {
				if cc, err := raftpb.DecodeConfChange(e.Data); err == nil {
					n.conf.applyConfChange(cc)
					v, l := n.conf.clone()
					if n.cfg.OnConfigChange != nil {
						n.cfg.OnConfigChange(v, l)
					}
					n.resolveConfWaiter(e.Index, nil)
				}
			}
			if n.cfg.Apply != nil {
				n.cfg.Apply([]raftpb.Entry{e})
			}
			n.appliedAt.Store(e.Index)
			n.waiters.resolve(e.Index, e.Term)
			n.appliedBan.close()
		}
	}
}

func (n *Node) tick() {
	n.tickCount++
	switch n.state {
	case Leader:
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		n.checkCatchUps()
		n.resolvePendingReads()
	default:
		n.electionElapsed++
		if n.electionElapsed >= n.electionTimeout && n.conf.isVoter(n.id) {
			n.campaign()
		}
	}
}

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.randomTimeout()
}

func (n *Node) setTerm(term uint64) {
	if term > n.term {
		n.term = term
		n.termA.Store(term)
		n.log.hs.Term = term
		n.log.hsDirty = true
	}
}

func (n *Node) setVote(vote uint64) {
	n.vote = vote
	n.log.hs.Vote = vote
	n.log.hsDirty = true
}

func (n *Node) becomeFollower(term, lead uint64) {
	wasLeader := n.state == Leader
	// setTerm raises hs.Term, so the comparison has to be made before it.
	// Only a term change clears the vote; a leader stepping down within its
	// own term has already voted in that term.
	advanced := term > n.term
	n.setTerm(term)
	if advanced {
		n.setVote(0)
	}
	n.state = Follower
	n.stateA.Store(int32(Follower))
	n.lead = lead
	n.leadA.Store(lead)
	n.preVote = false
	n.votes = nil
	n.resetElectionTimer()
	if wasLeader {
		n.abandonPending()
	}
}

// abandonPending fails every caller waiting on an entry that is not yet
// applied. The entry may still commit under the next leader, so callers
// retry and the state machine's request dedup returns the first result.
func (n *Node) abandonPending() {
	n.waiters.dropFrom(n.log.committed+1, ErrLeadershipLost)
	n.failConfWaiters(ErrLeadershipLost)
	for id, cu := range n.catchUps {
		cu.resp <- ErrLeadershipLost
		delete(n.catchUps, id)
		n.conf.removeLearner(id)
	}
	for _, r := range n.pendingReads {
		n.replyRead(r, 0, ErrNotLeader)
	}
	n.pendingReads = nil
	for _, r := range n.readInflight {
		n.replyRead(r, 0, ErrNotLeader)
	}
	n.readInflight = nil
	for _, r := range n.readWaiters {
		n.replyRead(r, 0, ErrNotLeader)
	}
	n.readWaiters = nil
}

func (n *Node) replyRead(r readRequest, index uint64, err error) {
	if r.resp != nil {
		r.resp <- readResult{index: index, err: err}
		return
	}
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgReadIndexResp, To: r.from, From: n.id,
		Term: n.term, Index: index,
	})
}

func (n *Node) campaign() {
	n.resetElectionTimer()
	n.state = Candidate
	n.stateA.Store(int32(Candidate))
	n.lead = 0
	n.leadA.Store(0)
	n.preVote = true
	n.votes = map[uint64]bool{n.id: true}
	last, lastTerm := n.log.lastIndex(), n.log.lastTerm()
	for _, id := range n.conf.voterIDs() {
		if id == n.id {
			continue
		}
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgRequestVote, To: id, From: n.id,
			Term: n.term + 1, PreVote: true, LastIndex: last, LastTerm: lastTerm,
		})
	}
	n.tallyVotes()
}

func (n *Node) startElection() {
	n.setTerm(n.term + 1)
	n.setVote(n.id)
	n.preVote = false
	n.state = Candidate
	n.stateA.Store(int32(Candidate))
	n.lead = 0
	n.leadA.Store(0)
	n.votes = map[uint64]bool{n.id: true}
	n.resetElectionTimer()
	last, lastTerm := n.log.lastIndex(), n.log.lastTerm()
	for _, id := range n.conf.voterIDs() {
		if id == n.id {
			continue
		}
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgRequestVote, To: id, From: n.id,
			Term: n.term, LastIndex: last, LastTerm: lastTerm,
		})
	}
	n.tallyVotes()
}

func (n *Node) tallyVotes() {
	if n.state != Candidate {
		return
	}
	granted, rejected := 0, 0
	for _, g := range n.votes {
		if g {
			granted++
		} else {
			rejected++
		}
	}
	need := majority(n.conf.voterCount())
	if granted >= need {
		if n.preVote {
			n.startElection()
		} else {
			n.becomeLeader()
		}
		return
	}
	if rejected >= need {
		n.becomeFollower(n.term, 0)
	}
}

func (n *Node) becomeLeader() {
	n.logger.Info("became leader", "term", n.term)
	n.state = Leader
	n.stateA.Store(int32(Leader))
	n.lead = n.id
	n.leadA.Store(n.id)
	n.heartbeatElapsed = 0
	n.resetElectionTimer()
	voters, learners := n.conf.clone()
	n.nextIndex = make(map[uint64]uint64, len(voters)+len(learners))
	n.matchIndex = make(map[uint64]uint64, len(voters)+len(learners))
	n.lastAckTick = make(map[uint64]int64, len(voters))
	last := n.log.lastIndex()
	for id := range voters {
		n.nextIndex[id] = last + 1
		n.lastAckTick[id] = n.tickCount
	}
	for id := range learners {
		n.nextIndex[id] = last + 1
	}
	// A no-op entry commits the new term, which lets the leader advance
	// its commit index without waiting for a client write.
	if err := n.log.append([]raftpb.Entry{{Index: last + 1, Term: n.term}}); err != nil {
		n.logger.Error("append no-op entry", "err", err)
		n.becomeFollower(n.term, 0)
		return
	}
	n.broadcastAppend()
}

func (n *Node) handlePropose(p proposal) {
	if n.state != Leader {
		p.resp <- proposalResult{err: ErrNotLeader}
		return
	}
	ent := raftpb.Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: p.data}
	if err := n.log.append([]raftpb.Entry{ent}); err != nil {
		n.logger.Error("append proposal", "err", err)
		p.resp <- proposalResult{err: err}
		return
	}
	w := waiter{index: ent.Index, term: ent.Term, ch: make(chan error, 1)}
	n.waiters.add(w)
	p.resp <- proposalResult{index: ent.Index, term: ent.Term, done: w.ch}
}

// handleRead serves a local read-index request.
func (n *Node) handleRead(r readRequest) {
	if n.state != Leader {
		if n.lead != 0 && n.lead != n.id {
			n.readWaiters = append(n.readWaiters, r)
			n.pumpReads()
			return
		}
		n.replyRead(r, 0, ErrNotLeader)
		return
	}
	if n.quorumActive() {
		n.replyRead(r, n.log.committed, nil)
		return
	}
	n.pendingReads = append(n.pendingReads, r)
	n.broadcastAppend()
}

// pumpReads forwards at most one batch of waiting reads to the leader.
// Only waiters registered before the message was sent may use its answer,
// because a later read needs the commit index as of its own start time.
func (n *Node) pumpReads() {
	if len(n.readWaiters) == 0 || len(n.readInflight) > 0 {
		return
	}
	n.readInflight = n.readWaiters
	n.readWaiters = nil
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgReadIndex, To: n.lead, From: n.id, Term: n.term,
	})
}

func (n *Node) resolvePendingReads() {
	if len(n.pendingReads) == 0 || !n.quorumActive() {
		return
	}
	idx := n.log.committed
	for _, r := range n.pendingReads {
		n.replyRead(r, idx, nil)
	}
	n.pendingReads = nil
}

// quorumActive reports whether a majority of voters acknowledged this
// leader within one base election timeout.
func (n *Node) quorumActive() bool {
	voters := n.conf.voterIDs()
	active := 0
	for _, id := range voters {
		if id == n.id {
			active++
			continue
		}
		if n.tickCount-n.lastAckTick[id] < int64(n.cfg.ElectionTicks) {
			active++
		}
	}
	return active >= majority(len(voters))
}

func (n *Node) handleConf(c confRequest) {
	if n.state != Leader {
		c.resp <- ErrNotLeader
		return
	}
	if !n.confChangeAllowed() {
		c.resp <- ErrPendingConf
		return
	}
	switch c.cc.Type {
	case raftpb.ConfAddNode:
		if n.conf.isVoter(c.cc.NodeID) {
			c.resp <- nil
			return
		}
		n.conf.addLearner(c.cc.NodeID, c.cc.Address)
		if n.cfg.SetPeer != nil {
			n.cfg.SetPeer(c.cc.NodeID, c.cc.Address)
		}
		n.nextIndex[c.cc.NodeID] = n.log.lastIndex() + 1
		n.matchIndex[c.cc.NodeID] = 0
		n.catchUps[c.cc.NodeID] = &catchUp{
			cc: c.cc, resp: c.resp, target: n.log.lastIndex(), startTick: n.tickCount,
		}
		n.sendAppend(c.cc.NodeID)
	case raftpb.ConfRemoveNode:
		if !n.conf.isVoter(c.cc.NodeID) {
			c.resp <- nil
			return
		}
		idx, err := n.proposeConfChange(c.cc)
		if err != nil {
			c.resp <- err
			return
		}
		n.confWaitersMu.Lock()
		n.confWaiters[idx] = c.resp
		n.confWaitersMu.Unlock()
		n.broadcastAppend()
	default:
		c.resp <- fmt.Errorf("raft: unknown conf change type %d", c.cc.Type)
	}
}

func (n *Node) proposeConfChange(cc raftpb.ConfChange) (uint64, error) {
	ent := raftpb.Entry{
		Index: n.log.lastIndex() + 1, Term: n.term,
		Type: raftpb.EntryConfChange, Data: raftpb.EncodeConfChange(cc),
	}
	if err := n.log.append([]raftpb.Entry{ent}); err != nil {
		return 0, err
	}
	return ent.Index, nil
}

// confChangeAllowed permits one membership change at a time and only after
// the previous one is applied.
func (n *Node) confChangeAllowed() bool {
	idx := n.log.lastConfIndex()
	return idx == 0 || idx <= n.appliedAt.Load()
}

func (n *Node) checkCatchUps() {
	for id, cu := range n.catchUps {
		if n.matchIndex[id] >= cu.target {
			delete(n.catchUps, id)
			idx, err := n.proposeConfChange(cu.cc)
			if err != nil {
				cu.resp <- err
				continue
			}
			n.confWaitersMu.Lock()
			n.confWaiters[idx] = cu.resp
			n.confWaitersMu.Unlock()
			n.broadcastAppend()
			continue
		}
		if n.tickCount-cu.startTick > int64(10*n.cfg.ElectionTicks) {
			delete(n.catchUps, id)
			n.conf.removeLearner(id)
			if n.cfg.RemovePeer != nil {
				n.cfg.RemovePeer(id)
			}
			cu.resp <- ErrCatchUpFailed
		}
	}
}

func (n *Node) resolveConfWaiter(index uint64, err error) {
	n.confWaitersMu.Lock()
	if ch, ok := n.confWaiters[index]; ok {
		ch <- err
		delete(n.confWaiters, index)
	}
	n.confWaitersMu.Unlock()
}

func (n *Node) failConfWaiters(err error) {
	n.confWaitersMu.Lock()
	for idx, ch := range n.confWaiters {
		ch <- err
		delete(n.confWaiters, idx)
	}
	n.confWaitersMu.Unlock()
}

func (n *Node) handleCompact(resp chan error) {
	applied := n.appliedAt.Load()
	if applied <= n.log.snapIndex {
		resp <- nil
		return
	}
	term, ok := n.log.term(applied)
	if !ok {
		resp <- fmt.Errorf("raft: applied index %d has no term", applied)
		return
	}
	if err := n.writeSnapshot(applied, term); err != nil {
		resp <- err
		return
	}
	conf := n.conf.confChanges()
	if err := n.log.compactTo(applied, term, conf); err != nil {
		resp <- err
		return
	}
	n.removeOldSnapshots(applied)
	n.logger.Info("compacted log", "index", applied, "term", term, "wal_bytes", n.cfg.Storage.Size())
	resp <- nil
}

func (n *Node) writeSnapshot(index, term uint64) error {
	if n.cfg.CreateSnapshot == nil {
		return ErrSnapshotUnavail
	}
	if err := os.MkdirAll(n.cfg.SnapDir, 0o755); err != nil {
		return fmt.Errorf("raft: create snapshot dir: %w", err)
	}
	final := n.snapshotPath(index, term)
	if _, err := os.Stat(final); err == nil {
		return nil
	}
	tmp := final + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("raft: create snapshot file: %w", err)
	}
	if err := n.cfg.CreateSnapshot(index, term, f); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("raft: write snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("raft: sync snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("raft: close snapshot: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		return fmt.Errorf("raft: publish snapshot: %w", err)
	}
	return nil
}

func (n *Node) snapshotPath(index, term uint64) string {
	return filepath.Join(n.cfg.SnapDir, fmt.Sprintf("snap-%016d-%016d.snap", index, term))
}

// removeOldSnapshots keeps only the newest snapshot file.
func (n *Node) removeOldSnapshots(latestIndex uint64) {
	entries, err := os.ReadDir(n.cfg.SnapDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "snap-") {
			continue
		}
		idx, ok := parseSnapIndex(e.Name())
		if ok && idx < latestIndex {
			os.Remove(filepath.Join(n.cfg.SnapDir, e.Name()))
		}
	}
}

func parseSnapIndex(name string) (uint64, bool) {
	parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(name, "snap-"), ".snap"), "-")
	if len(parts) != 2 {
		return 0, false
	}
	idx, err := strconv.ParseUint(parts[0], 10, 64)
	return idx, err == nil
}
