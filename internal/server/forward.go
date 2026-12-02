// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/respclient"
)

// Cluster maps node IDs to the client-facing address of each node. The
// leader's entry is what a follower dials to forward a command and what a
// MOVED or ASK reply carries.
type Cluster struct {
	mu sync.RWMutex
	m  map[uint64]string
}

// NewCluster returns a cluster view with the given client addresses.
func NewCluster(addrs map[uint64]string) *Cluster {
	c := &Cluster{m: make(map[uint64]string, len(addrs))}
	for id, a := range addrs {
		c.m[id] = a
	}
	return c
}

// Addr returns the client address of node id.
func (c *Cluster) Addr(id uint64) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	a, ok := c.m[id]
	return a, ok
}

// Set records or replaces the client address of node id.
func (c *Cluster) Set(id uint64, addr string) {
	c.mu.Lock()
	c.m[id] = addr
	c.mu.Unlock()
}

// Snapshot copies the view, in ascending ID order.
func (c *Cluster) Snapshot() map[uint64]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[uint64]string, len(c.m))
	for id, a := range c.m {
		out[id] = a
	}
	return out
}

// forwarder keeps a pool of client connections to the leader so a follower
// can relay commands. Connections are per-leader-address; a leader change
// closes the old pool on the next use.
type forwarder struct {
	opts respclient.Options
	max  int

	mu    sync.Mutex
	addr  string
	idle  []*respclient.Client
	dials int
}

func newForwarder(opts respclient.Options, max int) *forwarder {
	if max <= 0 {
		max = 64
	}
	return &forwarder{opts: opts, max: max}
}

// do runs one command against addr, borrowing a pooled connection.
func (f *forwarder) do(ctx context.Context, addr string, args []string) (resp.Value, error) {
	c, err := f.acquire(ctx, addr)
	if err != nil {
		return resp.Value{}, err
	}
	v, err := c.Do(ctx, args...)
	if err != nil {
		c.Close()
		return resp.Value{}, err
	}
	f.release(addr, c)
	return v, nil
}

func (f *forwarder) acquire(ctx context.Context, addr string) (*respclient.Client, error) {
	f.mu.Lock()
	if f.addr != addr {
		// A new leader: the old pool is useless.
		for _, c := range f.idle {
			c.Close()
		}
		f.idle = nil
		f.addr = addr
	}
	if n := len(f.idle); n > 0 {
		c := f.idle[n-1]
		f.idle = f.idle[:n-1]
		f.mu.Unlock()
		return c, nil
	}
	f.dials++
	f.mu.Unlock()
	c, err := respclient.Dial(ctx, addr, f.opts)
	if err != nil {
		f.mu.Lock()
		f.dials--
		f.mu.Unlock()
		return nil, err
	}
	return c, nil
}

func (f *forwarder) release(addr string, c *respclient.Client) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addr != addr || len(f.idle) >= f.max {
		c.Close()
		f.dials--
		return
	}
	f.idle = append(f.idle, c)
}

func (f *forwarder) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.idle {
		c.Close()
	}
	f.idle = nil
}

// errNoLeader is returned when no node is known to be the leader.
var errNoLeader = errors.New("no leader is known")

// errLeadershipChanging is returned when the node remembers itself as the
// leader but has not settled into the leader state yet.
var errLeadershipChanging = errors.New("leadership is changing")

// notLeader serves a command that arrived at a follower. In forwarding mode
// the command is relayed to the leader and its reply returned verbatim; in
// redirect mode the client gets MOVED for a leader confirmed within the
// election timeout and ASK for one last seen before that.
func (s *Server) notLeader(ctx context.Context, args []string) resp.Value {
	if s.opts.Redirect {
		return s.redirectReply()
	}
	v, err := s.forward(ctx, args)
	if err != nil {
		return resp.NewError("CLUSTERDOWN " + err.Error())
	}
	return v
}

// redirectReply builds a MOVED or ASK reply for the current leader.
func (s *Server) redirectReply() resp.Value {
	kind, addr, err := s.leaderTarget()
	if err != nil {
		if errors.Is(err, errLeadershipChanging) {
			return resp.NewError("TRYAGAIN " + err.Error())
		}
		return resp.NewError("CLUSTERDOWN " + err.Error())
	}
	return resp.NewErrorf("%s %d %s", kind, s.raft.Leader(), addr)
}

// leaderTarget picks "MOVED" while the leader is heard from regularly and
// "ASK" once it has gone quiet, because the node's belief may be stale
// during an election and a client must not cache the address.
func (s *Server) leaderTarget() (kind, addr string, err error) {
	lead := s.raft.Leader()
	if lead == 0 {
		return "", "", errNoLeader
	}
	// A node that still remembers itself as leader but has stepped down
	// must not send the client back to itself; that would loop until the
	// election settles. Let the caller retry instead.
	if lead == s.opts.NodeID && !s.raft.IsLeader() {
		return "", "", errLeadershipChanging
	}
	addr, ok := s.cluster.Addr(lead)
	if !ok {
		return "", "", errors.New("leader has no client address configured")
	}
	if s.raft.LeaderAge() < s.raft.ElectionTimeout() {
		return "MOVED", addr, nil
	}
	return "ASK", addr, nil
}

// forward relays one command to the leader, re-resolving the leader when it
// answers with a redirect of its own, which happens during a transition.
func (s *Server) forward(ctx context.Context, args []string) (resp.Value, error) {
	const attempts = 4
	for i := 0; i < attempts; i++ {
		if ctx.Err() != nil {
			return resp.Value{}, ctx.Err()
		}
		_, addr, err := s.leaderTarget()
		if err != nil {
			if i == attempts-1 {
				return resp.Value{}, err
			}
			sleepCtx(ctx, 50*time.Millisecond)
			continue
		}
		v, err := s.fwd.do(ctx, addr, args)
		if err == nil {
			if rerr, ok := respclient.Err(v).(*respclient.ReplyError); ok {
				if code := rerr.Code(); code == "MOVED" || code == "ASK" || code == "TRYAGAIN" || code == "CLUSTERDOWN" {
					// The target is no longer a leader; resolve again.
					sleepCtx(ctx, 50*time.Millisecond)
					continue
				}
			}
			s.forwarded.Add(1)
			return v, nil
		}
		if i == attempts-1 {
			return resp.Value{}, err
		}
		sleepCtx(ctx, 50*time.Millisecond)
	}
	return resp.Value{}, errNoLeader
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
