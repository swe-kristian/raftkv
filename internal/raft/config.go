// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"sync"

	"github.com/swe-kristian/raftkv/internal/raftpb"
)

// clusterConfig tracks the voting and non-voting members. The Raft run
// loop reads it on every election and commit decision, while the apply
// goroutine updates it when a membership entry is applied, so all access
// goes through the lock.
type clusterConfig struct {
	mu       sync.RWMutex
	voters   map[uint64]string
	learners map[uint64]string
}

func newClusterConfig(voters map[uint64]string) *clusterConfig {
	c := &clusterConfig{
		voters:   make(map[uint64]string, len(voters)),
		learners: make(map[uint64]string),
	}
	for id, addr := range voters {
		c.voters[id] = addr
	}
	return c
}

// clone returns copies of both maps for callbacks and transport updates.
func (c *clusterConfig) clone() (voters, learners map[uint64]string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return copyMap(c.voters), copyMap(c.learners)
}

func (c *clusterConfig) voterIDs() []uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ids := make([]uint64, 0, len(c.voters))
	for id := range c.voters {
		ids = append(ids, id)
	}
	return ids
}

func (c *clusterConfig) isVoter(id uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.voters[id]
	return ok
}

func (c *clusterConfig) isMember(id uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if _, ok := c.voters[id]; ok {
		return true
	}
	_, ok := c.learners[id]
	return ok
}

func (c *clusterConfig) voterCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.voters)
}

func (c *clusterConfig) addLearner(id uint64, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.voters[id]; !ok {
		c.learners[id] = addr
	}
}

func (c *clusterConfig) removeLearner(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.learners, id)
}

// applyConfChange applies a membership change that has just been applied
// to the log. Adding a voter also drops it from the learner set.
func (c *clusterConfig) applyConfChange(cc raftpb.ConfChange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch cc.Type {
	case raftpb.ConfAddNode:
		c.voters[cc.NodeID] = cc.Address
		delete(c.learners, cc.NodeID)
	case raftpb.ConfRemoveNode:
		delete(c.voters, cc.NodeID)
		delete(c.learners, cc.NodeID)
	}
}

// confChanges renders the voting membership as a sequence of additions,
// which is how a snapshot records it. Learners are catch-up state, not part
// of the committed configuration, so they are left out; otherwise a restore
// would promote a learner to voter without a log entry.
func (c *clusterConfig) confChanges() []raftpb.ConfChange {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]raftpb.ConfChange, 0, len(c.voters))
	for id, addr := range c.voters {
		out = append(out, raftpb.ConfChange{Type: raftpb.ConfAddNode, NodeID: id, Address: addr})
	}
	return out
}

// rebuild recomputes the configuration from the bootstrap peers, the
// snapshot's membership, and the membership entries in the log. The
// snapshot, when present, replaces the bootstrap peers. Entries at or below
// applied are live; an unapplied add entry only promotes the node to a
// learner so catch-up can start.
func (c *clusterConfig) rebuild(initial map[uint64]string, snapConf []raftpb.ConfChange, entries []raftpb.Entry, applied uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.voters = copyMap(initial)
	c.learners = make(map[uint64]string)
	for _, cc := range snapConf {
		if cc.Type == raftpb.ConfAddNode {
			c.voters[cc.NodeID] = cc.Address
		} else {
			delete(c.voters, cc.NodeID)
		}
	}
	for _, e := range entries {
		if e.Type != raftpb.EntryConfChange {
			continue
		}
		cc, err := raftpb.DecodeConfChange(e.Data)
		if err != nil {
			continue
		}
		if e.Index <= applied {
			switch cc.Type {
			case raftpb.ConfAddNode:
				c.voters[cc.NodeID] = cc.Address
				delete(c.learners, cc.NodeID)
			case raftpb.ConfRemoveNode:
				delete(c.voters, cc.NodeID)
				delete(c.learners, cc.NodeID)
			}
			continue
		}
		if cc.Type == raftpb.ConfAddNode {
			if _, ok := c.voters[cc.NodeID]; !ok {
				c.learners[cc.NodeID] = cc.Address
			}
		}
	}
}

func copyMap(m map[uint64]string) map[uint64]string {
	out := make(map[uint64]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// majority returns the number of votes needed out of n voters.
func majority(n int) int {
	return n/2 + 1
}
