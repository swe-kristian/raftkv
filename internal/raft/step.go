// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"errors"
	"fmt"
	"os"
	"sort"

	"github.com/swe-kristian/raftkv/internal/raftpb"
)

func (n *Node) step(m raftpb.Message) {
	if m.Term > n.term {
		switch {
		case m.Type == raftpb.MsgRequestVote && m.PreVote:
			// A pre-vote never forces a term change.
		case m.Type == raftpb.MsgRequestVoteResp && m.PreVote:
			// Neither does its answer.
		default:
			lead := uint64(0)
			switch m.Type {
			case raftpb.MsgAppend, raftpb.MsgInstallSnapshot, raftpb.MsgReadIndexResp:
				lead = m.From
			}
			n.becomeFollower(m.Term, lead)
		}
	}
	switch m.Type {
	case raftpb.MsgRequestVote:
		n.handleRequestVote(m)
	case raftpb.MsgRequestVoteResp:
		n.handleVoteResp(m)
	case raftpb.MsgAppend:
		n.handleAppend(m)
	case raftpb.MsgAppendResp:
		n.handleAppendResp(m)
	case raftpb.MsgInstallSnapshot:
		n.handleInstallSnapshot(m)
	case raftpb.MsgInstallSnapshotResp:
		n.handleInstallSnapshotResp(m)
	case raftpb.MsgReadIndex:
		n.handleReadIndexMsg(m)
	case raftpb.MsgReadIndexResp:
		n.handleReadIndexResp(m)
	}
}

func (n *Node) handleRequestVote(m raftpb.Message) {
	// A node outside the voting configuration, for example one that was
	// just removed, gets no vote and so cannot disrupt the cluster.
	if !n.conf.isVoter(m.From) {
		return
	}
	if m.PreVote {
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgRequestVoteResp, To: m.From, From: n.id,
			Term: m.Term, Reject: !n.canPreVote(m), PreVote: true,
		})
		return
	}
	granted := m.Term == n.term && (n.vote == 0 || n.vote == m.From) && n.logUpToDate(m.LastIndex, m.LastTerm)
	if granted {
		n.setVote(m.From)
		n.resetElectionTimer()
	}
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgRequestVoteResp, To: m.From, From: n.id,
		Term: n.term, Reject: !granted,
	})
}

// canPreVote implements the pre-vote grant rules. The last check rejects a
// pre-vote while a leader is alive, which stops a partitioned or removed
// node from pushing the term up and forcing elections.
func (n *Node) canPreVote(m raftpb.Message) bool {
	if m.Term < n.term {
		return false
	}
	if m.Term == n.term && (n.state == Leader || (n.vote != 0 && n.vote != m.From)) {
		return false
	}
	if !n.logUpToDate(m.LastIndex, m.LastTerm) {
		return false
	}
	if n.lead != 0 && n.electionElapsed < n.cfg.ElectionTicks {
		return false
	}
	return true
}

func (n *Node) logUpToDate(lastIndex, lastTerm uint64) bool {
	lt, li := n.log.lastTerm(), n.log.lastIndex()
	return lastTerm > lt || (lastTerm == lt && lastIndex >= li)
}

func (n *Node) handleVoteResp(m raftpb.Message) {
	if n.state != Candidate || m.PreVote != n.preVote {
		return
	}
	if !n.conf.isVoter(m.From) {
		return
	}
	if granted, seen := n.votes[m.From]; seen && granted {
		return
	}
	n.votes[m.From] = !m.Reject
	n.tallyVotes()
}

func (n *Node) handleAppend(m raftpb.Message) {
	if m.Term < n.term {
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgAppendResp, To: m.From, From: n.id, Term: n.term, Reject: true,
		})
		return
	}
	if n.state != Follower || n.lead != m.From {
		n.becomeFollower(m.Term, m.From)
	}
	n.resetElectionTimer()
	n.noteLeaderContact()
	if m.PrevIndex > 0 {
		t, ok := n.log.term(m.PrevIndex)
		if !ok || t != m.PrevTerm {
			n.msgs = append(n.msgs, raftpb.Message{
				Type: raftpb.MsgAppendResp, To: m.From, From: n.id, Term: n.term,
				Reject: true, Index: n.log.conflictHint(m.PrevIndex),
			})
			return
		}
	}
	if err := n.appendFollowerEntries(m.Entries); err != nil {
		n.logger.Error("append entries", "err", err, "from", m.From)
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgAppendResp, To: m.From, From: n.id, Term: n.term, Reject: true,
		})
		return
	}
	if m.Commit > n.log.committed {
		n.log.setCommit(min(m.Commit, n.log.lastIndex()))
	}
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgAppendResp, To: m.From, From: n.id, Term: n.term, Index: n.log.lastIndex(),
	})
}

// appendFollowerEntries merges a leader's suffix: matching entries are
// skipped, the first conflict truncates the log, and a gap is an error.
func (n *Node) appendFollowerEntries(ents []raftpb.Entry) error {
	for i := range ents {
		e := ents[i]
		if e.Index <= n.log.lastIndex() {
			if t, ok := n.log.term(e.Index); ok && t == e.Term {
				continue
			}
			if err := n.log.truncateFrom(e.Index); err != nil {
				return err
			}
			n.waiters.dropFrom(e.Index, ErrProposalDropped)
			n.failConfWaiters(ErrProposalDropped)
			return n.log.append(ents[i:])
		}
		if e.Index != n.log.lastIndex()+1 {
			return fmt.Errorf("raft: missing parent entry %d", n.log.lastIndex()+1)
		}
		return n.log.append(ents[i:])
	}
	return nil
}

func (n *Node) handleAppendResp(m raftpb.Message) {
	if n.state != Leader || m.Term < n.term {
		return
	}
	if !n.conf.isMember(m.From) {
		return
	}
	n.lastAckTick[m.From] = n.tickCount
	if m.Reject {
		hint := m.Index
		if hint < 1 {
			hint = 1
		}
		if n.nextIndex[m.From] > hint {
			n.nextIndex[m.From] = hint
		} else if n.nextIndex[m.From] > 1 {
			n.nextIndex[m.From]--
		}
		n.sendAppend(m.From)
		n.resolvePendingReads()
		return
	}
	if m.Index > n.matchIndex[m.From] {
		n.matchIndex[m.From] = m.Index
		if n.nextIndex[m.From] <= m.Index {
			n.nextIndex[m.From] = m.Index + 1
		}
	}
	n.maybeCommit()
	// An acknowledgement of an already-caught-up follower, including a
	// heartbeat, carries nothing new. Sending another append for it makes
	// the follower answer again and the pair spins at full speed, so only
	// keep replicating while the follower is actually behind.
	if n.nextIndex[m.From] <= n.log.lastIndex() {
		n.sendAppend(m.From)
	}
	n.checkCatchUps()
	n.resolvePendingReads()
}

// maybeCommit advances the commit index to the highest entry replicated on
// a majority, but only for entries from the current term (Raft 5.4.2).
func (n *Node) maybeCommit() {
	voters := n.conf.voterIDs()
	matches := make([]uint64, 0, len(voters))
	for _, id := range voters {
		if id == n.id {
			matches = append(matches, n.log.lastIndex())
			continue
		}
		matches = append(matches, n.matchIndex[id])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	quorum := matches[len(matches)/2]
	if quorum > n.log.committed {
		if t, ok := n.log.term(quorum); ok && t == n.term {
			n.log.setCommit(quorum)
		}
	}
}

func (n *Node) broadcastAppend() {
	if n.state != Leader {
		return
	}
	voters, learners := n.conf.clone()
	for id := range voters {
		if id != n.id {
			n.sendAppend(id)
		}
	}
	for id := range learners {
		if id != n.id {
			n.sendAppend(id)
		}
	}
}

func (n *Node) sendAppend(to uint64) {
	if n.state != Leader || n.snapBusy[to] {
		return
	}
	next, ok := n.nextIndex[to]
	if !ok {
		return
	}
	if next < n.log.first {
		n.sendSnapshot(to)
		return
	}
	prev := next - 1
	prevTerm, ok := n.log.term(prev)
	if !ok {
		n.sendSnapshot(to)
		return
	}
	ents := n.log.entriesFrom(next, n.cfg.MaxEntriesPerMsg)
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgAppend, To: to, From: n.id, Term: n.term,
		PrevIndex: prev, PrevTerm: prevTerm, Commit: n.log.committed, Entries: ents,
	})
}

// sendSnapshot ships one chunk. One chunk is in flight per follower, and
// the follower's acknowledgement carries the offset for the next one.
func (n *Node) sendSnapshot(to uint64) {
	if n.snapBusy[to] {
		return
	}
	snapIndex, snapTerm := n.log.snapIndex, n.log.snapTerm
	if snapIndex == 0 {
		n.logger.Warn("no snapshot to send", "to", to)
		return
	}
	f, err := os.Open(n.snapshotPath(snapIndex, snapTerm))
	if err != nil {
		n.logger.Error("open snapshot for transfer", "err", err)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		n.logger.Error("stat snapshot for transfer", "err", err)
		return
	}
	size := uint64(st.Size())
	off := n.snapOffset[to]
	if off >= size {
		off = 0
	}
	chunk := uint64(n.cfg.SnapshotChunkSize)
	if chunk > size-off {
		chunk = size - off
	}
	buf := make([]byte, chunk)
	if _, err := f.ReadAt(buf, int64(off)); err != nil {
		n.logger.Error("read snapshot chunk", "err", err)
		return
	}
	n.snapBusy[to] = true
	// Progress is anchored to the snapshot until the install finishes, so a
	// heartbeat cannot interleave an AppendEntries the follower must reject.
	n.nextIndex[to] = snapIndex + 1
	n.matchIndex[to] = 0
	msg := raftpb.Message{
		Type: raftpb.MsgInstallSnapshot, To: to, From: n.id, Term: n.term,
		Index: snapIndex, SnapTerm: snapTerm, Offset: off, Data: buf,
		Done: off+uint64(len(buf)) >= size,
	}
	if off == 0 {
		msg.Conf = n.conf.confChanges()
	}
	n.msgs = append(n.msgs, msg)
}

func (n *Node) snapshotSize(index, term uint64) uint64 {
	st, err := os.Stat(n.snapshotPath(index, term))
	if err != nil {
		return 0
	}
	return uint64(st.Size())
}

func (n *Node) handleInstallSnapshotResp(m raftpb.Message) {
	if n.state != Leader {
		return
	}
	n.snapBusy[m.From] = false
	if m.Reject {
		n.snapOffset[m.From] = 0
		n.sendAppend(m.From)
		return
	}
	if m.Offset >= n.snapshotSize(m.Index, m.SnapTerm) {
		delete(n.snapOffset, m.From)
		// The follower's log now ends at the snapshot, whatever it held
		// before. A stale higher match would send entries it cannot take.
		n.matchIndex[m.From] = m.Index
		n.nextIndex[m.From] = m.Index + 1
		n.maybeCommit()
		n.sendAppend(m.From)
		return
	}
	n.snapOffset[m.From] = m.Offset
	n.sendSnapshot(m.From)
}

func (n *Node) handleInstallSnapshot(m raftpb.Message) {
	if m.Term < n.term {
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgInstallSnapshotResp, To: m.From, From: n.id,
			Term: n.term, Index: m.Index, SnapTerm: m.SnapTerm, Reject: true,
		})
		return
	}
	if n.state != Follower || n.lead != m.From {
		n.becomeFollower(m.Term, m.From)
	}
	n.resetElectionTimer()
	n.noteLeaderContact()
	if m.Index <= n.log.snapIndex && n.snapTmp == nil {
		// A duplicate or stale snapshot: ack with the full size so the leader
		// resumes AppendEntries instead of streaming the whole file again.
		if size := n.snapshotSize(m.Index, m.SnapTerm); size > 0 {
			n.msgs = append(n.msgs, raftpb.Message{
				Type: raftpb.MsgInstallSnapshotResp, To: m.From, From: n.id,
				Term: n.term, Index: m.Index, SnapTerm: m.SnapTerm, Offset: size,
			})
			return
		}
	}
	if m.Offset == 0 {
		n.startSnapshotInstall(m)
	}
	if n.snapTmp == nil || n.snapTmpIndex != m.Index || n.snapTmpTerm != m.SnapTerm {
		n.snapTmpOffset = 0
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgInstallSnapshotResp, To: m.From, From: n.id,
			Term: n.term, Index: m.Index, SnapTerm: m.SnapTerm,
		})
		return
	}
	if m.Offset != n.snapTmpOffset {
		n.msgs = append(n.msgs, raftpb.Message{
			Type: raftpb.MsgInstallSnapshotResp, To: m.From, From: n.id,
			Term: n.term, Index: m.Index, SnapTerm: m.SnapTerm, Offset: n.snapTmpOffset,
		})
		return
	}
	if len(m.Data) > 0 {
		if _, err := n.snapTmp.Write(m.Data); err != nil {
			n.logger.Error("write snapshot chunk", "err", err)
			n.abortSnapshotInstall()
			return
		}
		n.snapTmpOffset += uint64(len(m.Data))
	}
	n.msgs = append(n.msgs, raftpb.Message{
		Type: raftpb.MsgInstallSnapshotResp, To: m.From, From: n.id,
		Term: n.term, Index: m.Index, SnapTerm: m.SnapTerm, Offset: n.snapTmpOffset,
	})
	if m.Done {
		n.finishSnapshotInstall(m)
	}
}

func (n *Node) startSnapshotInstall(m raftpb.Message) {
	n.abortSnapshotInstall()
	if err := os.MkdirAll(n.cfg.SnapDir, 0o755); err != nil {
		n.logger.Error("create snapshot dir", "err", err)
		return
	}
	f, err := os.CreateTemp(n.cfg.SnapDir, "install-*.tmp")
	if err != nil {
		n.logger.Error("create snapshot temp file", "err", err)
		return
	}
	n.snapTmp = f
	n.snapTmpIndex, n.snapTmpTerm, n.snapTmpOffset = m.Index, m.SnapTerm, 0
}

func (n *Node) abortSnapshotInstall() {
	if n.snapTmp == nil {
		return
	}
	name := n.snapTmp.Name()
	n.snapTmp.Close()
	os.Remove(name)
	n.snapTmp = nil
}

func (n *Node) finishSnapshotInstall(m raftpb.Message) {
	tmp := n.snapTmp
	n.snapTmp = nil
	if err := tmp.Sync(); err != nil {
		n.logger.Error("sync installed snapshot", "err", err)
	}
	tmp.Close()
	final := n.snapshotPath(n.snapTmpIndex, n.snapTmpTerm)
	if err := os.Rename(tmp.Name(), final); err != nil {
		n.logger.Error("publish installed snapshot", "err", err)
		return
	}
	if n.cfg.RestoreSnapshot != nil {
		f, err := os.Open(final)
		if err != nil {
			n.logger.Error("open installed snapshot", "err", err)
			return
		}
		rerr := n.cfg.RestoreSnapshot(n.snapTmpIndex, n.snapTmpTerm, f)
		f.Close()
		if rerr != nil {
			n.logger.Error("restore installed snapshot", "err", rerr)
			return
		}
	}
	if err := n.log.resetToSnapshot(n.snapTmpIndex, n.snapTmpTerm, m.Conf); err != nil {
		n.logger.Error("truncate log after snapshot install", "err", err)
		return
	}
	n.conf.rebuild(n.cfg.Peers, m.Conf, nil, n.snapTmpIndex)
	if n.cfg.OnConfigChange != nil {
		v, l := n.conf.clone()
		n.cfg.OnConfigChange(v, l)
	}
	n.appliedAt.Store(n.snapTmpIndex)
	n.waiters.resolveUpTo(n.snapTmpIndex)
	n.waiters.dropFrom(n.snapTmpIndex+1, ErrProposalDropped)
	n.removeOldSnapshots(n.snapTmpIndex)
	n.logger.Info("installed snapshot", "index", n.snapTmpIndex, "term", n.snapTmpTerm)
}

func (n *Node) handleReadIndexMsg(m raftpb.Message) {
	if n.state != Leader {
		return
	}
	r := readRequest{from: m.From}
	if n.quorumActive() {
		n.replyRead(r, n.log.committed, nil)
		return
	}
	n.pendingReads = append(n.pendingReads, r)
	n.broadcastAppend()
}

func (n *Node) handleReadIndexResp(m raftpb.Message) {
	for _, r := range n.readInflight {
		n.replyRead(r, m.Index, nil)
	}
	n.readInflight = nil
	n.pumpReads()
}

var errIgnore = errors.New("raft: ignored")
