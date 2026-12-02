// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/swe-kristian/raftkv/internal/raftpb"
	"github.com/swe-kristian/raftkv/internal/wal"
)

// ErrTruncateCommitted is returned when a log truncation would discard a
// committed entry. It indicates a leader with a stale log, which the
// protocol is supposed to prevent.
var ErrTruncateCommitted = errors.New("raft: refusing to truncate committed entries")

// raftLog is the in-memory log backed by the WAL. Entry i lives at
// entries[i-first], and poss holds the WAL position of each entry so a
// truncation can cut the log at any index.
type raftLog struct {
	wal     *wal.Log
	entries []raftpb.Entry
	poss    []wal.Pos
	first   uint64

	snapIndex uint64
	snapTerm  uint64
	snapConf  []raftpb.ConfChange

	committed uint64
	// queued is the highest entry index handed to the apply loop.
	queued uint64

	hs      raftpb.HardState
	hsDirty bool

	// Atomic mirrors for lock-free readers outside the run loop.
	committedA atomic.Uint64
	snapIndexA atomic.Uint64
	lastIndexA atomic.Uint64
}

// loadRaftLog replays the WAL and rebuilds the in-memory log. Replays are
// idempotent: duplicate or out-of-order entries are skipped, which makes a
// crash between a snapshot rewrite and the old-file delete harmless.
func loadRaftLog(w *wal.Log) (*raftLog, error) {
	l := &raftLog{wal: w, first: 1}
	err := w.Replay(func(r wal.Record) error {
		switch r.Type {
		case wal.RecHardState:
			hs, err := raftpb.DecodeHardState(r.Payload)
			if err != nil {
				return fmt.Errorf("raft: decode hardstate: %w", err)
			}
			l.hs = hs
		case wal.RecEntry:
			e, err := raftpb.DecodeEntry(r.Payload)
			if err != nil {
				return fmt.Errorf("raft: decode entry: %w", err)
			}
			if e.Index == l.lastIndex()+1 {
				l.entries = append(l.entries, e)
				l.poss = append(l.poss, r.Pos)
			}
		case wal.RecSnapshot:
			sr, err := raftpb.DecodeSnapshotRecord(r.Payload)
			if err != nil {
				return fmt.Errorf("raft: decode snapshot record: %w", err)
			}
			l.applySnapshotRecord(sr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	l.committed = l.hs.Commit
	if l.committed < l.snapIndex {
		l.committed = l.snapIndex
	}
	// The state machine is restored to the snapshot before Start, so the
	// committed tail above it is replayed through the apply loop.
	l.committedA.Store(l.committed)
	l.snapIndexA.Store(l.snapIndex)
	l.lastIndexA.Store(l.lastIndex())
	return l, nil
}

func (l *raftLog) applySnapshotRecord(sr raftpb.SnapshotRecord) {
	if sr.Index < l.snapIndex {
		return
	}
	l.snapIndex = sr.Index
	l.snapTerm = sr.Term
	l.snapConf = sr.Conf
	l.first = sr.Index + 1
	if len(l.entries) > 0 {
		cut := int64(sr.Index) - int64(l.entries[0].Index) + 1
		if cut >= int64(len(l.entries)) {
			l.entries, l.poss = nil, nil
		} else if cut > 0 {
			l.entries = l.entries[cut:]
			l.poss = l.poss[cut:]
		}
	}
}

func (l *raftLog) lastIndex() uint64 {
	if n := len(l.entries); n > 0 {
		return l.entries[n-1].Index
	}
	return l.snapIndex
}

func (l *raftLog) lastTerm() uint64 {
	if n := len(l.entries); n > 0 {
		return l.entries[n-1].Term
	}
	return l.snapTerm
}

// term returns the term of the entry at index i, if the log still holds it.
// Index zero is the empty log, whose term is zero by definition; the leader
// needs that answer to send the first entry to an empty follower.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i == 0 {
		return 0, true
	}
	if i == l.snapIndex && l.snapIndex > 0 {
		return l.snapTerm, true
	}
	if i >= l.first && i <= l.lastIndex() {
		return l.entries[i-l.first].Term, true
	}
	return 0, false
}

// entriesFrom returns up to max entries starting at from, without copying.
// The caller must encode them before the log mutates again.
func (l *raftLog) entriesFrom(from uint64, max int) []raftpb.Entry {
	if from < l.first || from > l.lastIndex() || max <= 0 {
		return nil
	}
	ents := l.entries[from-l.first:]
	if len(ents) > max {
		ents = ents[:max]
	}
	return ents
}

func (l *raftLog) append(ents []raftpb.Entry) error {
	if len(ents) == 0 {
		return nil
	}
	if ents[0].Index != l.lastIndex()+1 {
		return fmt.Errorf("raft: append gap: have %d, got %d", l.lastIndex(), ents[0].Index)
	}
	payloads := make([][]byte, len(ents))
	for i := range ents {
		payloads[i] = raftpb.EncodeEntry(nil, ents[i])
	}
	poss, err := l.wal.AppendBatch(wal.RecEntry, payloads)
	if err != nil {
		return fmt.Errorf("raft: persist entries: %w", err)
	}
	l.entries = append(l.entries, ents...)
	l.poss = append(l.poss, poss...)
	l.lastIndexA.Store(l.lastIndex())
	return nil
}

// truncateFrom drops the entry at index and everything after it, including
// on disk. Committed entries are never dropped.
func (l *raftLog) truncateFrom(index uint64) error {
	if index <= l.snapIndex {
		return fmt.Errorf("raft: truncation at %d is inside the snapshot", index)
	}
	if index > l.lastIndex() {
		return nil
	}
	if index <= l.committed {
		return fmt.Errorf("%w: index %d, committed %d", ErrTruncateCommitted, index, l.committed)
	}
	pos := l.poss[index-l.first]
	if err := l.wal.TruncateTail(pos); err != nil {
		return fmt.Errorf("raft: truncate wal: %w", err)
	}
	l.entries = l.entries[:index-l.first]
	l.poss = l.poss[:index-l.first]
	l.lastIndexA.Store(l.lastIndex())
	return nil
}

// compactTo drops every entry up to and including index and records the
// snapshot metadata as the new head of the WAL.
func (l *raftLog) compactTo(index, term uint64, conf []raftpb.ConfChange) error {
	if index < l.first {
		return fmt.Errorf("raft: compaction at %d precedes first entry %d", index, l.first)
	}
	if index > l.lastIndex() {
		return fmt.Errorf("raft: compaction at %d is past the last entry %d", index, l.lastIndex())
	}
	pos := l.poss[index-l.first]
	if err := l.wal.RewriteHead(pos, snapshotRecord(term, index, conf)); err != nil {
		return fmt.Errorf("raft: compact wal: %w", err)
	}
	l.entries = l.entries[index-l.first+1:]
	l.poss = l.poss[index-l.first+1:]
	l.snapIndex, l.snapTerm, l.snapConf = index, term, conf
	l.first = index + 1
	l.snapIndexA.Store(index)
	l.lastIndexA.Store(l.lastIndex())
	return nil
}

// resetToSnapshot discards the whole log and starts again from a snapshot
// installed by the leader.
func (l *raftLog) resetToSnapshot(index, term uint64, conf []raftpb.ConfChange) error {
	head := snapshotRecord(term, index, conf)
	if len(l.entries) > 0 {
		pos := l.poss[len(l.poss)-1]
		if err := l.wal.RewriteHead(pos, head); err != nil {
			return fmt.Errorf("raft: install snapshot wal: %w", err)
		}
	} else if _, err := l.wal.Append(wal.RecSnapshot, head[0].Payload); err != nil {
		return fmt.Errorf("raft: install snapshot wal: %w", err)
	}
	l.entries, l.poss = nil, nil
	l.snapIndex, l.snapTerm, l.snapConf = index, term, conf
	l.first = index + 1
	if l.committed < index {
		l.committed = index
	}
	if l.queued < index {
		l.queued = index
	}
	l.committedA.Store(l.committed)
	l.snapIndexA.Store(index)
	l.lastIndexA.Store(l.lastIndex())
	return nil
}

func snapshotRecord(term, index uint64, conf []raftpb.ConfChange) []wal.Record {
	return []wal.Record{{
		Type:    wal.RecSnapshot,
		Payload: raftpb.EncodeSnapshotRecord(raftpb.SnapshotRecord{Term: term, Index: index, Conf: conf}),
	}}
}

// persistHardState flushes a dirty term, vote, or commit to the WAL.
func (l *raftLog) persistHardState() error {
	if !l.hsDirty {
		return nil
	}
	if _, err := l.wal.Append(wal.RecHardState, raftpb.EncodeHardState(l.hs)); err != nil {
		return fmt.Errorf("raft: persist hardstate: %w", err)
	}
	l.hsDirty = false
	return nil
}

func (l *raftLog) setCommit(c uint64) {
	if c > l.committed {
		l.committed = c
		l.committedA.Store(c)
		l.hs.Commit = c
		l.hsDirty = true
	}
}

// conflictHint returns the first index of the term that conflicts with
// prevIndex, so the leader can back up a whole term at a time.
func (l *raftLog) conflictHint(prevIndex uint64) uint64 {
	if prevIndex > l.lastIndex() {
		return l.lastIndex() + 1
	}
	if prevIndex < l.first {
		return l.first
	}
	t, _ := l.term(prevIndex)
	i := prevIndex
	for i > l.first {
		prev, ok := l.term(i - 1)
		if !ok || prev != t {
			break
		}
		i--
	}
	return i
}

// lastConfIndex returns the index of the newest membership entry, or zero.
func (l *raftLog) lastConfIndex() uint64 {
	for i := len(l.entries) - 1; i >= 0; i-- {
		if l.entries[i].Type == raftpb.EntryConfChange {
			return l.entries[i].Index
		}
	}
	return 0
}

// readyEntries returns committed entries that have not been applied yet.
func (l *raftLog) readyEntries() []raftpb.Entry {
	if l.queued >= l.committed {
		return nil
	}
	from := l.queued + 1
	if from < l.first {
		from = l.first
	}
	return l.entriesFrom(from, int(l.committed-from)+1)
}
