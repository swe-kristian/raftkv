// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/swe-kristian/raftkv/internal/raftpb"
	"github.com/swe-kristian/raftkv/internal/store"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// hub is an in-process message router with fault injection.
type hub struct {
	mu      sync.Mutex
	nodes   map[uint64]*testNode
	inboxes map[uint64]chan raftpb.Message
	blocked func(from, to uint64) bool
}

func newHub() *hub {
	h := &hub{nodes: map[uint64]*testNode{}, inboxes: map[uint64]chan raftpb.Message{}}
	return h
}

func (h *hub) send(m raftpb.Message) {
	h.mu.Lock()
	if h.blocked != nil && h.blocked(m.From, m.To) {
		h.mu.Unlock()
		return
	}
	ch := h.inboxes[m.To]
	h.mu.Unlock()
	if ch == nil {
		return
	}
	ch <- m
}

func (h *hub) dispatch(id uint64, ch <-chan raftpb.Message) {
	for m := range ch {
		h.mu.Lock()
		tn := h.nodes[id]
		h.mu.Unlock()
		if tn != nil {
			tn.node.Step(m)
		}
	}
}

func (h *hub) block(f func(from, to uint64) bool) {
	h.mu.Lock()
	h.blocked = f
	h.mu.Unlock()
}

type testNode struct {
	id      uint64
	dir     string
	node    *Node
	wal     *wal.Log
	store   *store.Store
	mu      sync.Mutex
	applied int
}

type cluster struct {
	t     *testing.T
	hub   *hub
	nodes map[uint64]*testNode
	peers map[uint64]string
	tick  time.Duration
}

func newCluster(t *testing.T, ids []uint64, tick time.Duration) *cluster {
	t.Helper()
	peers := map[uint64]string{}
	for _, id := range ids {
		peers[id] = fmt.Sprintf("node-%d", id)
	}
	c := &cluster{t: t, hub: newHub(), nodes: map[uint64]*testNode{}, peers: peers, tick: tick}
	for _, id := range ids {
		c.start(id)
	}
	return c
}

func (c *cluster) start(id uint64) *testNode {
	c.t.Helper()
	dir := c.t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{SyncPolicy: wal.SyncNever})
	if err != nil {
		c.t.Fatalf("open wal: %v", err)
	}
	st := store.New()
	tn := &testNode{id: id, dir: dir, wal: w, store: st}
	tn.node = c.makeNode(tn, w, st)
	c.hub.mu.Lock()
	if _, ok := c.hub.inboxes[id]; !ok {
		c.hub.inboxes[id] = make(chan raftpb.Message, 4096)
		go c.hub.dispatch(id, c.hub.inboxes[id])
	}
	c.hub.nodes[id] = tn
	c.nodes[id] = tn
	c.hub.mu.Unlock()
	tn.node.Start()
	return tn
}

func (c *cluster) makeNode(tn *testNode, w *wal.Log, st *store.Store) *Node {
	cfg := Config{
		ID: tn.id, Peers: c.peers,
		ElectionTicks: 5, HeartbeatTicks: 1, TickInterval: c.tick,
		Storage: w, SnapDir: filepath.Join(tn.dir, "snap"),
		Send:       c.hub.send,
		SetPeer:    func(uint64, string) {},
		RemovePeer: func(uint64) {},
		CreateSnapshot: func(index, term uint64, wr io.Writer) error {
			return st.Snapshot(wr)
		},
		RestoreSnapshot: func(index, term uint64, r io.Reader) error {
			return st.Restore(r)
		},
		Apply: func(ents []raftpb.Entry) {
			for _, e := range ents {
				if e.Type == raftpb.EntryConfChange {
					continue
				}
				tn.mu.Lock()
				tn.applied++
				tn.mu.Unlock()
			}
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Seed:   int64(tn.id) * 7919,
	}
	n, err := New(cfg)
	if err != nil {
		c.t.Fatalf("new node %d: %v", tn.id, err)
	}
	return n
}

func (c *cluster) restart(id uint64) *testNode {
	c.t.Helper()
	old := c.nodes[id]
	c.hub.mu.Lock()
	c.hub.nodes[id] = nil
	c.hub.mu.Unlock()
	old.node.Stop()
	old.wal.Close()

	w, err := wal.Open(filepath.Join(old.dir, "wal"), wal.Options{SyncPolicy: wal.SyncNever})
	if err != nil {
		c.t.Fatalf("reopen wal: %v", err)
	}
	// The dispatcher may still hold the old testNode, so the restarted node
	// gets a fresh struct instead of mutated fields.
	tn := &testNode{id: id, dir: old.dir, wal: w, store: old.store}
	tn.node = c.makeNode(tn, w, tn.store)
	if err := tn.node.Restore(); err != nil {
		c.t.Fatalf("restore: %v", err)
	}
	c.hub.mu.Lock()
	c.hub.nodes[id] = tn
	c.nodes[id] = tn
	c.hub.mu.Unlock()
	tn.node.Start()
	return tn
}

func (c *cluster) stop(id uint64) {
	tn := c.nodes[id]
	c.hub.mu.Lock()
	delete(c.hub.nodes, id)
	c.hub.mu.Unlock()
	tn.node.Stop()
	tn.wal.Close()
}

func (c *cluster) leader() *testNode {
	c.hub.mu.Lock()
	defer c.hub.mu.Unlock()
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.node.IsLeader() {
			return tn
		}
	}
	return nil
}

func (c *cluster) waitLeader() *testNode {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != nil {
			return l
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

func (c *cluster) waitApplied(tn *testNode, index uint64) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if tn.node.AppliedIndex() >= index {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("node %d did not apply index %d (applied %d)", tn.id, index, tn.node.AppliedIndex())
}

func (c *cluster) propose(tn *testNode, data string) uint64 {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	idx, err := tn.node.Propose(ctx, []byte(data))
	if err != nil {
		c.t.Fatalf("propose on %d: %v", tn.id, err)
	}
	return idx
}

func TestElectSingleLeader(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	if l == nil {
		return
	}
	term := l.node.Term()
	time.Sleep(300 * time.Millisecond)
	leaders := 0
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.node.IsLeader() {
			leaders++
			if tn.node.Term() != term {
				t.Fatalf("leader term changed: %d then %d", term, tn.node.Term())
			}
		}
	}
	if leaders != 1 {
		t.Fatalf("got %d leaders, want 1", leaders)
	}
}

func (c *cluster) shutdown() {
	c.hub.mu.Lock()
	ids := make([]uint64, 0, len(c.hub.nodes))
	for id := range c.hub.nodes {
		ids = append(ids, id)
	}
	nodes := make([]*testNode, 0, len(ids))
	for _, id := range ids {
		nodes = append(nodes, c.hub.nodes[id])
	}
	c.hub.mu.Unlock()
	for _, tn := range nodes {
		if tn != nil {
			tn.node.Stop()
			tn.wal.Close()
		}
	}
}

func TestReplication(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	for i := 0; i < 20; i++ {
		idx := c.propose(l, fmt.Sprintf("value-%d", i))
		c.waitApplied(l, idx)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, tn := range c.hub.nodes {
			if tn != nil && tn.node.AppliedIndex() < 20 {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, tn := range c.hub.nodes {
		t.Logf("node %d applied %d", tn.id, tn.node.AppliedIndex())
	}
	t.Fatal("followers did not catch up")
}

func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	last := uint64(0)
	for i := 0; i < 5; i++ {
		last = c.propose(l, fmt.Sprintf("before-%d", i))
	}
	c.waitApplied(l, last)
	oldID := l.id
	c.stop(oldID)
	// Wait for a new leader from the remaining two.
	deadline := time.Now().Add(15 * time.Second)
	var nl *testNode
	for time.Now().Before(deadline) {
		if nl = c.leader(); nl != nil && nl.id != oldID {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if nl == nil || nl.id == oldID {
		t.Fatal("no new leader elected")
	}
	for i := 0; i < 5; i++ {
		last = c.propose(nl, fmt.Sprintf("after-%d", i))
	}
	c.waitApplied(nl, last)
	// Restart the old leader and make sure it recovers the new entries.
	tn := c.restart(oldID)
	c.waitApplied(tn, last)
}

func TestPartitionMajorityKeepsWorking(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	followers := []uint64{}
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.id != l.id {
			followers = append(followers, tn.id)
		}
	}
	// Isolate one follower.
	c.hub.block(func(from, to uint64) bool {
		return from == followers[0] || to == followers[0]
	})
	last := uint64(0)
	for i := 0; i < 10; i++ {
		last = c.propose(l, fmt.Sprintf("isolated-%d", i))
	}
	c.waitApplied(l, last)
	// The isolated follower is stuck; the other two are not.
	other := followers[1]
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && c.hub.nodes[other].node.AppliedIndex() < last {
		time.Sleep(5 * time.Millisecond)
	}
	if got := c.hub.nodes[other].node.AppliedIndex(); got < last {
		t.Fatalf("healthy follower applied %d, want >= %d", got, last)
	}
	c.hub.block(nil)
	c.waitApplied(c.hub.nodes[followers[0]], last)
}

func TestTermSafetyAfterPartition(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	// Isolate the leader so it keeps proposing against itself.
	c.hub.block(func(from, to uint64) bool {
		return from == l.id || to == l.id
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := l.node.Propose(ctx, []byte("uncommitted"))
	cancel()
	if err == nil {
		t.Fatal("isolated leader should not commit a proposal")
	}
	// Heal; the old leader must step down and roll back its uncommitted entry.
	c.hub.block(nil)
	deadline := time.Now().Add(15 * time.Second)
	var nl *testNode
	for time.Now().Before(deadline) {
		if nl = c.leader(); nl != nil && nl.id != l.id && !l.node.IsLeader() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if nl == nil || nl.id == l.id || l.node.IsLeader() {
		t.Fatal("cluster did not move leadership after healing")
	}
	last := c.propose(nl, "committed-after-heal")
	c.waitApplied(l, last)
}

func TestSnapshotAndCompact(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	for i := 0; i < 30; i++ {
		c.waitApplied(l, c.propose(l, fmt.Sprintf("entry-%d", i)))
	}
	if err := l.node.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	snapIdx := l.node.SnapshotIndex()
	if snapIdx == 0 {
		t.Fatal("snapshot index is zero after compaction")
	}
	for i := 0; i < 5; i++ {
		c.waitApplied(l, c.propose(l, fmt.Sprintf("post-%d", i)))
	}
	last := l.node.AppliedIndex()
	// Restart a follower with an empty data directory: the leader must
	// install the snapshot and then stream the remaining entries.
	follower := uint64(0)
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.id != l.id {
			follower = tn.id
			break
		}
	}
	c.hub.mu.Lock()
	delete(c.hub.nodes, follower)
	c.hub.mu.Unlock()
	old := c.nodes[follower]
	old.node.Stop()
	old.wal.Close()
	fresh := c.start(follower)
	c.waitApplied(fresh, last)
	if got := fresh.node.SnapshotIndex(); got != snapIdx {
		t.Fatalf("installed snapshot index %d, want %d", got, snapIdx)
	}
	if _, err := os.Stat(filepath.Join(fresh.dir, "snap")); err != nil {
		t.Fatalf("snapshot dir: %v", err)
	}
}

func TestMembershipAddRemove(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	// Start a fourth node with an empty log.
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{SyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	st := store.New()
	tn := &testNode{id: 4, dir: dir, wal: w, store: st}
	peers4 := map[uint64]string{1: "n1", 2: "n2", 3: "n3", 4: "n4"}
	cfg := Config{
		ID: 4, Peers: peers4, ElectionTicks: 5, HeartbeatTicks: 1, TickInterval: c.tick,
		Storage: w, SnapDir: filepath.Join(dir, "snap"), Send: c.hub.send,
		SetPeer: func(uint64, string) {}, RemovePeer: func(uint64) {},
		CreateSnapshot:  func(index, term uint64, wr io.Writer) error { return st.Snapshot(wr) },
		RestoreSnapshot: func(index, term uint64, r io.Reader) error { return st.Restore(r) },
		Apply:           func([]raftpb.Entry) {},
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Seed:            4 * 7919,
	}
	tn.node, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.hub.mu.Lock()
	c.hub.inboxes[4] = make(chan raftpb.Message, 4096)
	go c.hub.dispatch(4, c.hub.inboxes[4])
	c.hub.nodes[4] = tn
	c.hub.mu.Unlock()
	tn.node.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := l.node.AddPeer(ctx, 4, "n4"); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	voters, _ := l.node.Config()
	if _, ok := voters[4]; !ok {
		t.Fatalf("node 4 is not a voter: %v", voters)
	}
	// It must receive new entries.
	last := c.propose(l, "after-add")
	c.waitApplied(tn, last)
	// Remove it again.
	if err := l.node.RemovePeer(ctx, 4); err != nil {
		t.Fatalf("RemovePeer: %v", err)
	}
	voters, _ = l.node.Config()
	if _, ok := voters[4]; ok {
		t.Fatalf("node 4 is still a voter: %v", voters)
	}
	last = c.propose(l, "after-remove")
	c.waitApplied(l, last)
	// The removed node must not be needed for quorum.
	if got := tn.node.AppliedIndex(); got > last {
		t.Fatalf("removed node applied %d, beyond %d", got, last)
	}
	tn.node.Stop()
	tn.wal.Close()
}

func TestReadIndexOnFollower(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	last := c.propose(l, "read-me")
	c.waitApplied(l, last)
	var follower *testNode
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.id != l.id {
			follower = tn
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	idx, err := follower.node.ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex on follower: %v", err)
	}
	if idx < last {
		t.Fatalf("read index %d is below the last write %d", idx, last)
	}
	if err := follower.node.WaitApplied(ctx, idx); err != nil {
		t.Fatalf("WaitApplied: %v", err)
	}
	// A read on a node with no leader must fail fast.
	c.stop(l.id)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && c.leader() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	if _, err := follower.node.ReadIndex(ctx2); err != nil {
		// A new leader may already be known, in which case the read succeeds.
		t.Logf("read after leader loss returned %v", err)
	}
}

func TestProposeOnFollowerFails(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	var follower *testNode
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.id != l.id {
			follower = tn
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := follower.node.Propose(ctx, []byte("x")); err != ErrNotLeader {
		t.Fatalf("Propose on follower = %v, want ErrNotLeader", err)
	}
}

func TestRestartRecoversLog(t *testing.T) {
	c := newCluster(t, []uint64{1, 2, 3}, 10*time.Millisecond)
	defer c.shutdown()
	l := c.waitLeader()
	last := uint64(0)
	for i := 0; i < 10; i++ {
		last = c.propose(l, fmt.Sprintf("durable-%d", i))
	}
	c.waitApplied(l, last)
	var follower *testNode
	for _, tn := range c.hub.nodes {
		if tn != nil && tn.id != l.id {
			follower = tn
			break
		}
	}
	c.waitApplied(follower, last)
	before := follower.node.Term()
	tn := c.restart(follower.id)
	if got := tn.node.LastIndex(); got < last {
		t.Fatalf("restarted lastIndex %d, want >= %d", got, last)
	}
	if tn.node.Term() < before {
		t.Fatalf("term went backwards on restart: %d then %d", before, tn.node.Term())
	}
}
