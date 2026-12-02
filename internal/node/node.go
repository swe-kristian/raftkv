// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package node assembles one raftkv server process: the WAL, the key-value
// state machine, the Raft participant, the peer transport, and the RESP
// listener, plus the background loops for log compaction and TTL sweeping.
// The CLI, the chaos harness, the benchmark, and the integration tests all
// start nodes through here so they exercise the same wiring.
package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/swe-kristian/raftkv/internal/raft"
	"github.com/swe-kristian/raftkv/internal/server"
	"github.com/swe-kristian/raftkv/internal/store"
	"github.com/swe-kristian/raftkv/internal/tlsutil"
	"github.com/swe-kristian/raftkv/internal/transport"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// Peer is one cluster member's reachable addresses.
type Peer struct {
	// Raft is the peer-protocol address.
	Raft string
	// Client is the RESP address, used for forwarding and MOVED replies.
	Client string
}

// String renders the peer in the form encoded in membership entries.
func (p Peer) String() string { return p.Raft + "|" + p.Client }

// ParsePeer splits a membership-entry address into its parts.
func ParsePeer(s string) (Peer, error) {
	raftAddr, clientAddr, ok := strings.Cut(s, "|")
	if !ok || raftAddr == "" {
		return Peer{}, fmt.Errorf("node: peer address %q must be raft|client", s)
	}
	return Peer{Raft: raftAddr, Client: clientAddr}, nil
}

// Config configures one node.
type Config struct {
	ID      uint64
	Peers   map[uint64]Peer
	DataDir string
	// TLS names PEM files for the listeners and dials. TLSConfig is an
	// alternative in-memory configuration, which tests use. TLS wins when
	// both are set.
	TLS       *tlsutil.Files
	TLSConfig *tls.Config
	Redirect  bool
	Logger    *slog.Logger
	// Seed drives election timeout randomization. Zero uses the clock.
	Seed int64

	RaftListen      string
	RaftAdvertise   string
	ClientListen    string
	ClientAdvertise string

	ElectionTicks  int
	HeartbeatTicks int
	TickInterval   time.Duration
	DialTimeout    time.Duration

	Fsync         wal.SyncPolicy
	FsyncInterval time.Duration
	// SnapshotAfter is the number of log entries past the applied index that
	// triggers compaction. Zero means 10000.
	SnapshotAfter uint64
	// SnapshotEvery is how often the compaction check runs. Zero means 1s.
	SnapshotEvery time.Duration
	// SweepEvery is how often expired keys are collected. Zero means 1s.
	SweepEvery time.Duration
	// SweepBatch bounds keys removed per sweep. Zero means 1000.
	SweepBatch int
	MaxClients int
}

func (c *Config) defaults() error {
	if c.ID == 0 {
		return errors.New("node: ID must not be zero")
	}
	if c.DataDir == "" {
		return errors.New("node: DataDir is required")
	}
	if len(c.Peers) == 0 {
		return errors.New("node: Peers must include at least this node")
	}
	if _, ok := c.Peers[c.ID]; !ok {
		return fmt.Errorf("node: Peers must include this node (%d)", c.ID)
	}
	self := c.Peers[c.ID]
	if c.RaftListen == "" {
		c.RaftListen = self.Raft
	}
	if c.RaftAdvertise == "" {
		c.RaftAdvertise = self.Raft
	}
	if c.ClientListen == "" {
		c.ClientListen = self.Client
	}
	if c.ClientAdvertise == "" {
		c.ClientAdvertise = self.Client
	}
	if c.ElectionTicks <= 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks <= 0 {
		c.HeartbeatTicks = 1
	}
	if c.TickInterval <= 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 2 * time.Second
	}
	if c.SnapshotAfter == 0 {
		c.SnapshotAfter = 10000
	}
	if c.SnapshotEvery <= 0 {
		c.SnapshotEvery = time.Second
	}
	if c.SweepEvery <= 0 {
		c.SweepEvery = time.Second
	}
	if c.SweepBatch <= 0 {
		c.SweepBatch = 1000
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}

// Node is a running raftkv server.
type Node struct {
	cfg    Config
	logger *slog.Logger
	tls    *tls.Config

	wal   *wal.Log
	store *store.Store
	raft  *raft.Node
	tr    *transport.Transport
	srv   *server.Server

	cluster *server.Cluster

	ctx    context.Context
	cancel context.CancelFunc
	// serveWg tracks the two listener goroutines so Close can wait for
	// them without a channel that has to be closed from two places.
	serveWg sync.WaitGroup
	// serverErr / transportErr carry the first Serve error out of the
	// goroutines so Close can report it.
	errOnce sync.Once
	err     error
	// started is when Start was called, for INFO uptime.
	started time.Time
}

// Open prepares a node: it recovers the WAL, restores any snapshot, binds
// both listeners, and builds the Raft participant. Nothing runs until Start.
func Open(cfg Config) (*Node, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	tlsCfg := cfg.TLSConfig
	if cfg.TLS != nil {
		loaded, err := tlsutil.Load(cfg.TLS)
		if err != nil {
			return nil, err
		}
		tlsCfg = loaded
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("node: create data dir: %w", err)
	}
	w, err := wal.Open(filepath.Join(cfg.DataDir, "wal"), wal.Options{
		SyncPolicy:   cfg.Fsync,
		SyncInterval: cfg.FsyncInterval,
	})
	if err != nil {
		return nil, fmt.Errorf("node: open wal: %w", err)
	}
	st := store.New()
	n := &Node{
		cfg:     cfg,
		logger:  cfg.Logger,
		tls:     tlsCfg,
		wal:     w,
		store:   st,
		cluster: server.NewCluster(nil),
		started: time.Now(),
	}
	raftPeers := make(map[uint64]string, len(cfg.Peers))
	transportPeers := make(map[uint64]string, len(cfg.Peers))
	for id, p := range cfg.Peers {
		raftPeers[id] = p.String()
		if id != cfg.ID {
			transportPeers[id] = p.Raft
		}
		n.cluster.Set(id, p.Client)
	}
	tr, err := transport.New(transport.Options{
		ID:            cfg.ID,
		ListenAddr:    cfg.RaftListen,
		AdvertiseAddr: cfg.RaftAdvertise,
		Peers:         transportPeers,
		ServerTLS:     tlsCfg,
		ClientTLS:     tlsCfg,
		DialTimeout:   cfg.DialTimeout,
		Logger:        cfg.Logger,
	})
	if err != nil {
		w.Close()
		return nil, err
	}
	n.tr = tr
	srv, err := server.New(server.Options{
		NodeID:        cfg.ID,
		ListenAddr:    cfg.ClientListen,
		AdvertiseAddr: cfg.ClientAdvertise,
		TLS:           tlsCfg,
		ForwardTLS:    tlsCfg,
		Store:         st,
		Cluster:       n.cluster,
		Redirect:      cfg.Redirect,
		MaxClients:    cfg.MaxClients,
		ExtraInfo:     n.extraInfo,
		Logger:        cfg.Logger,
		// Raft and Store are set below, once the Raft node exists.
	})
	if err != nil {
		tr.Close()
		w.Close()
		return nil, err
	}
	n.srv = srv
	rn, err := raft.New(raft.Config{
		ID:              cfg.ID,
		Peers:           raftPeers,
		ElectionTicks:   cfg.ElectionTicks,
		HeartbeatTicks:  cfg.HeartbeatTicks,
		TickInterval:    cfg.TickInterval,
		Storage:         w,
		SnapDir:         filepath.Join(cfg.DataDir, "snap"),
		Send:            tr.Send,
		SetPeer:         n.setPeer,
		RemovePeer:      tr.RemovePeer,
		CreateSnapshot:  func(_, _ uint64, wr io.Writer) error { return st.Snapshot(wr) },
		RestoreSnapshot: func(_, _ uint64, r io.Reader) error { return st.Restore(r) },
		Apply:           srv.Executor().Apply,
		OnConfigChange:  n.onConfigChange,
		Logger:          cfg.Logger,
		Seed:            cfg.Seed,
	})
	if err != nil {
		srv.Close()
		tr.Close()
		w.Close()
		return nil, fmt.Errorf("node: open raft: %w", err)
	}
	n.raft = rn
	if err := rn.Restore(); err != nil {
		srv.Close()
		tr.Close()
		w.Close()
		return nil, fmt.Errorf("node: restore: %w", err)
	}
	srv.SetRaft(rn, st)
	return n, nil
}

// setPeer is the raft callback that registers a catch-up target. The
// membership entry carries raft|client, so both the transport and the
// server's cluster view learn the address from one string.
func (n *Node) setPeer(id uint64, addr string) {
	p, err := ParsePeer(addr)
	if err != nil {
		n.logger.Error("ignoring malformed peer address", "id", id, "addr", addr, "err", err)
		return
	}
	n.tr.SetPeer(id, p.Raft)
	n.cluster.Set(id, p.Client)
}

// onConfigChange mirrors the applied membership into the transport and the
// cluster view. Removed voters keep their transport entry so a final
// message can still reach them; the dial loop gives up on its own.
func (n *Node) onConfigChange(voters, _ map[uint64]string) {
	for id, addr := range voters {
		p, err := ParsePeer(addr)
		if err != nil {
			continue
		}
		if id != n.cfg.ID {
			n.tr.SetPeer(id, p.Raft)
		}
		n.cluster.Set(id, p.Client)
	}
}

func (n *Node) extraInfo(section string, w *strings.Builder) {
	switch section {
	case "raft":
		fmt.Fprintf(w, "snapshot_index:%d\r\n", n.raft.SnapshotIndex())
		fmt.Fprintf(w, "log_bytes:%d\r\n", n.raft.LogBytes())
		fmt.Fprintf(w, "fsync_policy:%s\r\n", n.cfg.Fsync)
		fmt.Fprintf(w, "snapshot_threshold:%d\r\n", n.cfg.SnapshotAfter)
		fmt.Fprintf(w, "data_dir:%s\r\n", n.cfg.DataDir)
	case "transport":
		sent, recv, acc, dropped := n.tr.Stats()
		fmt.Fprintf(w, "peer_messages_sent:%d\r\n", sent)
		fmt.Fprintf(w, "peer_messages_received:%d\r\n", recv)
		fmt.Fprintf(w, "peer_connections_accepted:%d\r\n", acc)
		fmt.Fprintf(w, "peer_messages_dropped:%d\r\n", dropped)
		fmt.Fprintf(w, "raft_addr:%s\r\n", n.cfg.RaftAdvertise)
		fmt.Fprintf(w, "tls_enabled:%t\r\n", n.tls != nil)
	}
}

// Start runs the transport, Raft, client server, and the maintenance loops.
func (n *Node) Start() {
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.started = time.Now()
	n.tr.SetHandler(n.raft.Step)
	// Each Serve blocks, so the call has to be inside the goroutine; go f(g())
	// would run g() on this goroutine and never reach the second Serve.
	n.serveWg.Add(2)
	go func() { defer n.serveWg.Done(); n.serve(n.tr.Serve(n.ctx)) }()
	go func() { defer n.serveWg.Done(); n.serve(n.srv.Serve()) }()
	n.raft.Start()
	go n.maintenance()
}

func (n *Node) serve(err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		n.errOnce.Do(func() { n.err = err })
	}
}

func (n *Node) maintenance() {
	snap := time.NewTicker(n.cfg.SnapshotEvery)
	sweep := time.NewTicker(n.cfg.SweepEvery)
	defer snap.Stop()
	defer sweep.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-snap.C:
			if n.raft.LastIndex()-n.raft.AppliedIndex() >= n.cfg.SnapshotAfter {
				if err := n.raft.Compact(); err != nil {
					n.logger.Warn("compaction failed", "err", err)
				}
			}
		case <-sweep.C:
			n.store.SweepExpired(n.cfg.SweepBatch)
		}
	}
}

// Close stops the client server first so in-flight replies finish, then
// Raft, the transport, and the WAL. It is idempotent.
func (n *Node) Close() error {
	if n.cancel == nil {
		return nil
	}
	n.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serr := n.srv.Shutdown(ctx)
	n.raft.Stop()
	terr := n.tr.Close()
	n.serveWg.Wait()
	werr := n.wal.Close()
	n.cancel = nil
	for _, err := range []error{serr, terr, werr} {
		if err != nil {
			return err
		}
	}
	return n.err
}

// ID returns the node's cluster ID.
func (n *Node) ID() uint64 { return n.cfg.ID }

// RaftAddr returns the advertised peer-protocol address.
func (n *Node) RaftAddr() string { return n.cfg.RaftAdvertise }

// ClientAddr returns the advertised RESP address.
func (n *Node) ClientAddr() string { return n.srv.AdvertiseAddr() }

// Raft exposes the consensus participant.
func (n *Node) Raft() *raft.Node { return n.raft }

// Store exposes the state machine.
func (n *Node) Store() *store.Store { return n.store }

// Server exposes the RESP server.
func (n *Node) Server() *server.Server { return n.srv }

// IsLeader reports whether this node accepts writes locally.
func (n *Node) IsLeader() bool { return n.raft.IsLeader() }

// Err returns the first error reported by a Serve loop, if any.
func (n *Node) Err() error { return n.err }

// AddPeer catches a new node up and adds it as a voter once it has the
// leader's log. It must be called on the leader.
func (n *Node) AddPeer(ctx context.Context, id uint64, p Peer) error {
	return n.raft.AddPeer(ctx, id, p.String())
}

// RemovePeer removes a voter. It must be called on the leader.
func (n *Node) RemovePeer(ctx context.Context, id uint64) error {
	return n.raft.RemovePeer(ctx, id)
}

// Uptime is how long the node has run.
func (n *Node) Uptime() time.Duration { return time.Since(n.started) }

// PeerList formats the peers for INFO.
func PeerList(peers map[uint64]Peer) string {
	ids := make([]int, 0, len(peers))
	for id := range peers {
		ids = append(ids, int(id))
	}
	var b strings.Builder
	for _, id := range ids {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(id))
		b.WriteByte('=')
		b.WriteString(peers[uint64(id)].String())
	}
	return b.String()
}
