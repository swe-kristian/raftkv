// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/raft"
	"github.com/swe-kristian/raftkv/internal/raftpb"
	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/store"
)

// requestPrefix tags a replicated client request: a request ID followed by
// the RESP-encoded command. Entries without it, such as a leader's no-op,
// are skipped by the apply loop.
var requestPrefix = []byte{'R', 'K', 0, 1}

// EncodeRequest builds the log payload for one client command.
func EncodeRequest(reqID uint64, args []string) []byte {
	out := make([]byte, 0, 16+len(args)*16)
	out = append(out, requestPrefix...)
	var id [8]byte
	binary.BigEndian.PutUint64(id[:], reqID)
	out = append(out, id[:]...)
	return append(out, resp.EncodeCommand(args)...)
}

// DecodeRequest parses a payload written by EncodeRequest.
func DecodeRequest(data []byte) (reqID uint64, args []string, ok bool) {
	if len(data) < len(requestPrefix)+8 || !bytes.HasPrefix(data, requestPrefix) {
		return 0, nil, false
	}
	reqID = binary.BigEndian.Uint64(data[len(requestPrefix):])
	cmds, err := resp.NewReader(bytes.NewReader(data[len(requestPrefix)+8:]), resp.Limits{}).ReadCommand()
	if err != nil || len(cmds) == 0 {
		return 0, nil, false
	}
	return reqID, cmds, true
}

// results maps request IDs to the reply the apply loop produced. A waiter
// removes its entry; entries whose waiter gave up, for example after a
// leadership change, are evicted in insertion order once the map reaches
// its cap, which bounds memory under churn.
type results struct {
	mu    sync.Mutex
	m     map[uint64]resp.Value
	order []uint64
	cap   int
}

func newResults(capacity int) *results {
	return &results{m: make(map[uint64]resp.Value, capacity), cap: capacity}
}

func (r *results) put(id uint64, v resp.Value) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[id] = v
	r.order = append(r.order, id)
	if len(r.order) > r.cap {
		old := r.order[0]
		r.order = r.order[1:]
		delete(r.m, old)
	}
}

func (r *results) take(id uint64) (resp.Value, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.m[id]
	if ok {
		delete(r.m, id)
	}
	return v, ok
}

func (r *results) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.m)
}

// Executor applies committed command entries to the store and publishes
// each reply under the request ID the proposing connection is waiting on.
// raft calls Apply from its apply goroutine, never concurrently.
type Executor struct {
	store   *store.Store
	results *results
	logger  *slog.Logger
	applied atomic.Uint64
}

// NewExecutor returns an executor over st. capacity bounds the orphaned
// result cache.
func NewExecutor(st *store.Store, capacity int, logger *slog.Logger) *Executor {
	if capacity <= 0 {
		capacity = 1 << 16
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Executor{store: st, results: newResults(capacity), logger: logger}
}

// Apply implements raft.Config.Apply for data entries.
func (e *Executor) Apply(entries []raftpb.Entry) {
	for i := range entries {
		ent := entries[i]
		if ent.Type != raftpb.EntryNormal || len(ent.Data) == 0 {
			continue
		}
		reqID, args, ok := DecodeRequest(ent.Data)
		if !ok {
			e.logger.Warn("skipping undecodable entry", "index", ent.Index, "term", ent.Term)
			continue
		}
		e.results.put(reqID, e.exec(args))
		e.applied.Add(1)
	}
}

// exec runs one command against the store. The name is upper-cased by the
// connection handler before it reaches the log.
func (e *Executor) exec(args []string) resp.Value {
	if len(args) == 0 {
		return resp.NewError(errInternal.Error())
	}
	cmd, ok := Commands[args[0]]
	if !ok || cmd.apply == nil {
		return resp.NewError(errInternal.Error())
	}
	return cmd.apply(e.store, args)
}

// Applied returns the number of data entries applied since start.
func (e *Executor) Applied() uint64 { return e.applied.Load() }

// Pending reports the size of the result cache, for INFO.
func (e *Executor) Pending() int { return e.results.len() }

// Raft is the consensus surface the server needs.
type Raft interface {
	Propose(ctx context.Context, data []byte) (uint64, error)
	ReadIndex(ctx context.Context) (uint64, error)
	WaitApplied(ctx context.Context, index uint64) error
	IsLeader() bool
	Leader() uint64
	LeaderAge() time.Duration
	ElectionTimeout() time.Duration
	Term() uint64
	AppliedIndex() uint64
	CommitIndex() uint64
	LastIndex() uint64
}

// propose replicates args and returns the reply the apply loop produced.
// notLeader is set when the node lost the lease between the caller's check
// and the proposal, so the caller can forward or redirect instead.
func (s *Server) propose(ctx context.Context, args []string) (v resp.Value, notLeader bool) {
	id := s.reqSeq.Add(1)
	_, err := s.raft.Propose(ctx, EncodeRequest(id, args))
	if err != nil {
		return s.proposeError(err), errors.Is(err, raft.ErrNotLeader)
	}
	v, ok := s.results.results.take(id)
	if !ok {
		s.logger.Error("applied entry left no result", "req_id", id)
		return resp.NewError(errInternal.Error()), false
	}
	return v, false
}

// proposeError maps raft outcomes to client replies. A leadership change
// during a write is not an error the client can do anything about except
// retry, so it is reported as TRYAGAIN the way Redis Cluster does.
func (s *Server) proposeError(err error) resp.Value {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return resp.NewError("CLUSTERDOWN leader unknown; retry")
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrProposalDropped):
		return resp.NewError("TRYAGAIN leadership changed during the write; retry the command")
	case errors.Is(err, raft.ErrStopped):
		return resp.NewError(errShuttingDown.Error())
	default:
		return resp.NewErrorf("ERR %v", err)
	}
}
