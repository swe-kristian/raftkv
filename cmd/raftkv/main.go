// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command raftkv runs one node of the raftkv cluster: a WAL-backed key-value
// store replicated with Raft and served over RESP2.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/swe-kristian/raftkv/internal/node"
	"github.com/swe-kristian/raftkv/internal/tlsutil"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// peerFlag collects repeated --peer id=raftAddr|clientAddr arguments.
type peerFlag map[uint64]node.Peer

func (p peerFlag) String() string {
	var b strings.Builder
	for id, peer := range p {
		fmt.Fprintf(&b, "%d=%s ", id, peer)
	}
	return strings.TrimSpace(b.String())
}

func (p peerFlag) Set(raw string) error {
	idText, addr, ok := strings.Cut(raw, "=")
	if !ok {
		return fmt.Errorf("peer %q must be id=raftAddr|clientAddr", raw)
	}
	var id uint64
	if _, err := fmt.Sscanf(idText, "%d", &id); err != nil || id == 0 {
		return fmt.Errorf("peer %q has an invalid id", raw)
	}
	peer, err := node.ParsePeer(addr)
	if err != nil {
		return fmt.Errorf("peer %q: %w", raw, err)
	}
	p[id] = peer
	return nil
}

func main() {
	var (
		id              = flag.Uint64("id", 1, "cluster node ID, unique and non-zero")
		dataDir         = flag.String("data-dir", "./data", "directory for the WAL, snapshots, and store")
		clientListen    = flag.String("listen", "127.0.0.1:6379", "RESP2 client listen address")
		clientAdvertise = flag.String("advertise", "", "address peers hand out in MOVED and ASK (default: --listen)")
		raftListen      = flag.String("raft-listen", "127.0.0.1:7000", "peer protocol listen address")
		raftAdvertise   = flag.String("raft-advertise", "", "peer protocol advertise address (default: --raft-listen)")
		redirect        = flag.Bool("redirect", false, "answer MOVED/ASK on followers instead of forwarding")
		fsync           = flag.String("fsync", "always", "WAL durability: always, interval, or never")
		fsyncInterval   = flag.Duration("fsync-interval", 20*time.Millisecond, "fsync interval for the interval policy")
		tick            = flag.Duration("tick", 100*time.Millisecond, "Raft tick interval")
		electionTicks   = flag.Int("election-ticks", 10, "election timeout in ticks")
		heartbeatTicks  = flag.Int("heartbeat-ticks", 1, "heartbeat interval in ticks")
		snapshotAfter   = flag.Uint64("snapshot-after", 10000, "unapplied entries that trigger compaction")
		tlsCert         = flag.String("tls-cert", "", "PEM certificate for the client and peer listeners")
		tlsKey          = flag.String("tls-key", "", "PEM private key for --tls-cert")
		tlsCA           = flag.String("tls-ca", "", "PEM CA that signs peer certificates; enables mutual TLS")
		logLevel        = flag.String("log-level", "info", "debug, info, warn, or error")
	)
	peers := peerFlag{}
	flag.Var(peers, "peer", "cluster member as id=raftAddr|clientAddr; repeat for every other node")
	flag.Parse()

	logger := newLogger(*logLevel)
	policy, err := wal.ParseSyncPolicy(*fsync)
	if err != nil {
		logger.Error("invalid fsync policy", "err", err)
		os.Exit(2)
	}
	if *clientAdvertise == "" {
		*clientAdvertise = *clientListen
	}
	if *raftAdvertise == "" {
		*raftAdvertise = *raftListen
	}
	self := node.Peer{Raft: *raftAdvertise, Client: *clientAdvertise}
	if _, exists := peers[*id]; !exists {
		peers[*id] = self
	}
	var tlsFiles *tlsutil.Files
	if *tlsCert != "" || *tlsKey != "" || *tlsCA != "" {
		tlsFiles = &tlsutil.Files{Cert: *tlsCert, Key: *tlsKey, CA: *tlsCA}
	}

	cfg := node.Config{
		ID:              *id,
		Peers:           peers,
		DataDir:         *dataDir,
		TLS:             tlsFiles,
		Redirect:        *redirect,
		Logger:          logger,
		RaftListen:      *raftListen,
		RaftAdvertise:   *raftAdvertise,
		ClientListen:    *clientListen,
		ClientAdvertise: *clientAdvertise,
		ElectionTicks:   *electionTicks,
		HeartbeatTicks:  *heartbeatTicks,
		TickInterval:    *tick,
		Fsync:           policy,
		FsyncInterval:   *fsyncInterval,
		SnapshotAfter:   *snapshotAfter,
	}
	n, err := node.Open(cfg)
	if err != nil {
		logger.Error("open node", "err", err)
		os.Exit(1)
	}
	n.Start()
	logger.Info("raftkv node started",
		"id", *id,
		"client", n.ClientAddr(),
		"raft", n.RaftAddr(),
		"fsync", policy,
		"redirect", *redirect,
	)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	logger.Info("shutting down")
	if err := n.Close(); err != nil {
		logger.Error("close node", "err", err)
		os.Exit(1)
	}
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
