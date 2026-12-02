// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package testcluster starts an in-process raftkv cluster over real TCP
// for integration tests, the chaos harness, and the benchmark's embedded
// mode. Each node gets its own data directory and a loopback port; a
// caller-provided proxy hook lets the chaos harness interpose a TCP proxy
// between peers without the nodes knowing.
package testcluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/swe-kristian/raftkv/internal/node"
	"github.com/swe-kristian/raftkv/internal/respclient"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// Options configures a cluster.
type Options struct {
	// IDs lists the voter IDs. Nil means 1, 2, 3.
	IDs []uint64
	// Dir is the base data directory; each node gets a subdirectory. Empty
	// means a fresh temporary directory that Close removes.
	Dir string
	// Proxy, when set, maps (from node, to node, real raft listen address) to
	// the address the from node should dial instead. It is how the chaos
	// harness inserts a per-link TCP proxy.
	Proxy func(from, to uint64, raftAddr string) string
	// TLS secures both the peer and client listeners.
	TLS *tls.Config
	// Redirect puts every node in MOVED/ASK mode instead of forwarding.
	Redirect bool
	// Fsync selects the WAL policy. The zero value, SyncAlways, is the
	// production default; tests that need speed pass SyncNever.
	Fsync         wal.SyncPolicy
	FsyncInterval time.Duration
	TickInterval  time.Duration
	ElectionTicks int
	SnapshotAfter uint64
	Logger        *slog.Logger
	// DialTimeout bounds peer dials. Zero means 2s.
	DialTimeout time.Duration
}

// Node is one cluster member with its addresses. Peer carries the
// advertised (possibly proxied) addresses; RaftListen is where the peer
// listener actually sits.
type Node struct {
	*node.Node
	Peer       node.Peer
	RaftListen string
	Dir        string
}

// Cluster is a set of running nodes.
type Cluster struct {
	opts  Options
	nodes map[uint64]*Node
	// peerMaps is the per-node peer configuration. With a proxy each node
	// dials a different address for the same peer, so one shared map is not
	// enough.
	peerMaps map[uint64]map[uint64]node.Peer
	mu       sync.Mutex
	// stopped records nodes the caller stopped explicitly so Close does not
	// try to stop them twice.
	stopped map[uint64]bool
	ownDir  bool
}

// Start opens and starts every node.
func Start(opts Options) (*Cluster, error) {
	if len(opts.IDs) == 0 {
		opts.IDs = []uint64{1, 2, 3}
	}
	ownDir := false
	if opts.Dir == "" {
		dir, err := os.MkdirTemp("", "raftkv-cluster-")
		if err != nil {
			return nil, err
		}
		opts.Dir = dir
		ownDir = true
	}
	c := &Cluster{opts: opts, nodes: map[uint64]*Node{}, peerMaps: map[uint64]map[uint64]node.Peer{}, stopped: map[uint64]bool{}, ownDir: ownDir}
	peers := map[uint64]node.Peer{}
	real := map[uint64]string{}
	for _, id := range opts.IDs {
		raftAddr, err := listenAddr()
		if err != nil {
			c.Close()
			return nil, err
		}
		clientAddr, err := listenAddr()
		if err != nil {
			c.Close()
			return nil, err
		}
		real[id] = raftAddr
		peers[id] = node.Peer{Raft: raftAddr, Client: clientAddr}
	}
	for _, from := range opts.IDs {
		pm := make(map[uint64]node.Peer, len(peers))
		for to, p := range peers {
			if opts.Proxy != nil {
				p.Raft = opts.Proxy(from, to, real[to])
			}
			pm[to] = p
		}
		c.peerMaps[from] = pm
	}
	for _, id := range opts.IDs {
		dir := filepath.Join(opts.Dir, fmt.Sprintf("node-%d", id))
		cfg := node.Config{
			ID:              id,
			Peers:           c.peerMaps[id],
			DataDir:         dir,
			RaftListen:      real[id],
			RaftAdvertise:   c.peerMaps[id][id].Raft,
			ClientListen:    peers[id].Client,
			ClientAdvertise: peers[id].Client,
			TLS:             nil,
			Redirect:        opts.Redirect,
			Logger:          opts.Logger,
			Fsync:           opts.Fsync,
			FsyncInterval:   opts.FsyncInterval,
			TickInterval:    opts.TickInterval,
			ElectionTicks:   opts.ElectionTicks,
			SnapshotAfter:   opts.SnapshotAfter,
			DialTimeout:     opts.DialTimeout,
			Seed:            int64(id) * 7919,
		}
		if opts.TLS != nil {
			// node.Config takes files; a shared in-memory config is passed
			// through the TLS field on the node package.
			cfg.TLSConfig = opts.TLS
		}
		n, err := node.Open(cfg)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("testcluster: open node %d: %w", id, err)
		}
		n.Start()
		c.nodes[id] = &Node{Node: n, Peer: c.peerMaps[id][id], RaftListen: real[id], Dir: dir}
	}
	return c, nil
}

func listenAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// IDs lists the node IDs in ascending order of first appearance.
func (c *Cluster) IDs() []uint64 { return append([]uint64(nil), c.opts.IDs...) }

// Node returns the running node with the given ID, or nil when stopped.
func (c *Cluster) Node(id uint64) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// Alive lists the IDs currently running.
func (c *Cluster) Alive() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for _, id := range c.opts.IDs {
		if !c.stopped[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

// Leader returns the ID of a node that believes it is the leader, or an
// error when none does by ctx's deadline.
func (c *Cluster) Leader(ctx context.Context) (uint64, error) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		c.mu.Lock()
		for _, id := range c.opts.IDs {
			if n := c.nodes[id]; n != nil && !c.stopped[id] && n.IsLeader() {
				c.mu.Unlock()
				return id, nil
			}
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("testcluster: no leader: %w", ctx.Err())
		case <-t.C:
		}
	}
}

// WaitHealthy waits for a leader and for every alive node to have applied
// the leader's commit index, which is when the cluster answers reads.
func (c *Cluster) WaitHealthy(ctx context.Context) (uint64, error) {
	id, err := c.Leader(ctx)
	if err != nil {
		return 0, err
	}
	lead := c.Node(id)
	target := lead.Raft().CommitIndex()
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		ok := true
		for _, nid := range c.Alive() {
			if c.Node(nid).Raft().AppliedIndex() < target {
				ok = false
			}
		}
		if ok {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("testcluster: nodes did not catch up to %d: %w", target, ctx.Err())
		case <-t.C:
		}
	}
}

// Client dials node id's RESP port.
func (c *Cluster) Client(id uint64, opts respclient.Options) (*respclient.Client, error) {
	n := c.Node(id)
	if n == nil {
		return nil, fmt.Errorf("testcluster: node %d is not running", id)
	}
	return respclient.Dial(context.Background(), n.Peer.Client, opts)
}

// Stop shuts one node down, keeping its data.
func (c *Cluster) Stop(id uint64) error {
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	if n == nil {
		return fmt.Errorf("testcluster: node %d is not running", id)
	}
	c.mu.Lock()
	c.stopped[id] = true
	c.mu.Unlock()
	return n.Close()
}

// Restart reopens a stopped node on its original addresses and data.
func (c *Cluster) Restart(id uint64) error {
	c.mu.Lock()
	old := c.nodes[id]
	stopped := c.stopped[id]
	c.mu.Unlock()
	if old == nil {
		return fmt.Errorf("testcluster: unknown node %d", id)
	}
	if !stopped {
		return fmt.Errorf("testcluster: node %d is running", id)
	}
	cfg := node.Config{
		ID:              id,
		Peers:           c.peerMaps[id],
		DataDir:         old.Dir,
		RaftListen:      old.RaftListen,
		RaftAdvertise:   c.peerMaps[id][id].Raft,
		ClientListen:    old.Peer.Client,
		ClientAdvertise: old.Peer.Client,
		Redirect:        c.opts.Redirect,
		Logger:          c.opts.Logger,
		Fsync:           c.opts.Fsync,
		FsyncInterval:   c.opts.FsyncInterval,
		TickInterval:    c.opts.TickInterval,
		ElectionTicks:   c.opts.ElectionTicks,
		SnapshotAfter:   c.opts.SnapshotAfter,
		DialTimeout:     c.opts.DialTimeout,
		Seed:            int64(id) * 7919,
	}
	if c.opts.TLS != nil {
		cfg.TLSConfig = c.opts.TLS
	}
	n, err := node.Open(cfg)
	if err != nil {
		return err
	}
	n.Start()
	c.mu.Lock()
	c.nodes[id] = &Node{Node: n, Peer: c.peerMaps[id][id], RaftListen: old.RaftListen, Dir: old.Dir}
	delete(c.stopped, id)
	c.mu.Unlock()
	return nil
}

// Close stops every running node and removes a temporary directory.
func (c *Cluster) Close() error {
	c.mu.Lock()
	nodes := make([]*Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	dir, own := c.opts.Dir, c.ownDir
	c.mu.Unlock()
	var first error
	for _, n := range nodes {
		if err := n.Close(); err != nil && first == nil {
			first = err
		}
	}
	if own {
		os.RemoveAll(dir)
	}
	return first
}

// DiscardLogger returns a logger that drops everything.
func DiscardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// ErrNoLeader is returned when no leader emerges.
var ErrNoLeader = errors.New("testcluster: no leader")
