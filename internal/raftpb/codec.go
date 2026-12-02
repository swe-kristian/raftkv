// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package raftpb defines the Raft message and log entry types and their
// compact binary encoding. The same encoding is used on the TCP transport
// and inside WAL records, so a decode bug shows up in both places.
package raftpb

import (
	"encoding/binary"
	"errors"
)

// EntryType distinguishes state machine commands from membership changes.
type EntryType uint8

const (
	// EntryNormal carries an opaque command for the state machine.
	EntryNormal EntryType = iota
	// EntryConfChange carries a ConfChange payload.
	EntryConfChange
)

// Entry is a single replicated log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// ConfChangeType selects an add or remove membership transition.
type ConfChangeType uint8

const (
	// ConfAddNode adds a voter after a catch-up phase.
	ConfAddNode ConfChangeType = iota + 1
	// ConfRemoveNode removes a voter.
	ConfRemoveNode
)

// ConfChange is the payload of an EntryConfChange entry.
type ConfChange struct {
	Type    ConfChangeType
	NodeID  uint64
	Address string
}

// MsgType enumerates Raft protocol messages.
type MsgType uint8

const (
	MsgRequestVote MsgType = iota + 1
	MsgRequestVoteResp
	MsgAppend
	MsgAppendResp
	MsgInstallSnapshot
	MsgInstallSnapshotResp
	MsgReadIndex
	MsgReadIndexResp
)

// Message is a Raft protocol message. Fields are a union: which ones are
// meaningful depends on Type.
type Message struct {
	Type    MsgType
	To      uint64
	From    uint64
	Term    uint64
	PreVote bool

	// MsgRequestVote: candidate log position.
	LastIndex uint64
	LastTerm  uint64

	// MsgAppend: log slice and leader commit.
	PrevIndex uint64
	PrevTerm  uint64
	Commit    uint64
	Entries   []Entry

	// MsgAppendResp: acked index, or the follower's conflict hint on reject.
	// MsgReadIndexResp: the read index.
	Index  uint64
	Reject bool

	// MsgInstallSnapshot: chunk payload.
	Offset uint64
	Data   []byte
	Done   bool
	// SnapTerm is the snapshot's term, sent with both snapshot messages.
	SnapTerm uint64
	// Conf carries the leader's membership with the first snapshot chunk.
	Conf []ConfChange
}

// HardState is the durable term, vote, and commit triple.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

var (
	ErrMalformed = errors.New("raftpb: malformed encoding")
	ErrTooLarge  = errors.New("raftpb: encoded size exceeds limit")
)

// MaxMessageSize bounds a decoded frame. Snapshots travel in chunks, so a
// larger value would indicate a corrupt or hostile frame.
const MaxMessageSize = 64 << 20

// MaxEntryData bounds a single entry payload.
const MaxEntryData = 32 << 20

type encoder struct{ b []byte }

func (e *encoder) u8(v uint8) { e.b = append(e.b, v) }
func (e *encoder) uvarint(v uint64) {
	e.b = binary.AppendUvarint(e.b, v)
}
func (e *encoder) bytes(v []byte) {
	e.uvarint(uint64(len(v)))
	e.b = append(e.b, v...)
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) fail() {
	if d.err == nil {
		d.err = ErrMalformed
	}
}

func (d *decoder) u8() uint8 {
	if d.err != nil || len(d.b) < 1 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil || uint64(len(d.b)) < n {
		d.fail()
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return append([]byte(nil), v...)
}

// EncodeEntry serializes one entry, including its index and term.
func EncodeEntry(dst []byte, ent Entry) []byte {
	e := encoder{b: dst}
	e.uvarint(ent.Index)
	e.uvarint(ent.Term)
	e.u8(uint8(ent.Type))
	e.bytes(ent.Data)
	return e.b
}

// DecodeEntry parses one entry produced by EncodeEntry.
func DecodeEntry(b []byte) (Entry, error) {
	d := decoder{b: b}
	var ent Entry
	ent.Index = d.uvarint()
	ent.Term = d.uvarint()
	ent.Type = EntryType(d.u8())
	ent.Data = d.bytes()
	if d.err != nil {
		return Entry{}, d.err
	}
	if len(d.b) != 0 {
		return Entry{}, ErrMalformed
	}
	return ent, nil
}

// EncodeEntries serializes a slice of entries.
func EncodeEntries(ents []Entry) []byte {
	var e encoder
	e.uvarint(uint64(len(ents)))
	for i := range ents {
		e.b = EncodeEntry(e.b, ents[i])
	}
	return e.b
}

// DecodeEntries parses a slice produced by EncodeEntries.
func DecodeEntries(b []byte) ([]Entry, error) {
	d := decoder{b: b}
	n := d.uvarint()
	if d.err != nil {
		return nil, d.err
	}
	if n > uint64(len(b)) {
		return nil, ErrMalformed
	}
	ents := make([]Entry, 0, min(n, 1<<20))
	for i := uint64(0); i < n && d.err == nil; i++ {
		idx := d.uvarint()
		term := d.uvarint()
		typ := d.u8()
		data := d.bytes()
		if d.err != nil {
			break
		}
		if len(data) > MaxEntryData {
			return nil, ErrTooLarge
		}
		ents = append(ents, Entry{Index: idx, Term: term, Type: EntryType(typ), Data: data})
	}
	if d.err != nil {
		return nil, d.err
	}
	if len(d.b) != 0 {
		return nil, ErrMalformed
	}
	return ents, nil
}

// EncodeConfChange serializes a membership change.
func EncodeConfChange(cc ConfChange) []byte {
	var e encoder
	e.u8(uint8(cc.Type))
	e.uvarint(cc.NodeID)
	e.bytes([]byte(cc.Address))
	return e.b
}

// DecodeConfChange parses a membership change.
func DecodeConfChange(b []byte) (ConfChange, error) {
	d := decoder{b: b}
	var cc ConfChange
	cc.Type = ConfChangeType(d.u8())
	cc.NodeID = d.uvarint()
	cc.Address = string(d.bytes())
	if d.err != nil {
		return ConfChange{}, d.err
	}
	return cc, nil
}

// EncodeHardState serializes a HardState.
func EncodeHardState(hs HardState) []byte {
	var e encoder
	e.uvarint(hs.Term)
	e.uvarint(hs.Vote)
	e.uvarint(hs.Commit)
	return e.b
}

// DecodeHardState parses a HardState.
func DecodeHardState(b []byte) (HardState, error) {
	d := decoder{b: b}
	var hs HardState
	hs.Term = d.uvarint()
	hs.Vote = d.uvarint()
	hs.Commit = d.uvarint()
	if d.err != nil {
		return HardState{}, d.err
	}
	return hs, nil
}

// SnapshotRecord is the durable marker written to the head of a compacted
// WAL. It names the snapshot file the state machine must restore.
type SnapshotRecord struct {
	Term  uint64
	Index uint64
	Conf  []ConfChange
}

// EncodeSnapshotRecord serializes a snapshot marker plus the configuration
// that was live when the snapshot was taken.
func EncodeSnapshotRecord(sr SnapshotRecord) []byte {
	var e encoder
	e.uvarint(sr.Term)
	e.uvarint(sr.Index)
	e.uvarint(uint64(len(sr.Conf)))
	for _, cc := range sr.Conf {
		e.b = append(e.b, EncodeConfChange(cc)...)
	}
	return e.b
}

// DecodeSnapshotRecord parses a snapshot marker.
func DecodeSnapshotRecord(b []byte) (SnapshotRecord, error) {
	d := decoder{b: b}
	var sr SnapshotRecord
	sr.Term = d.uvarint()
	sr.Index = d.uvarint()
	n := d.uvarint()
	if d.err != nil {
		return SnapshotRecord{}, d.err
	}
	for i := uint64(0); i < n && d.err == nil; i++ {
		typ := ConfChangeType(d.u8())
		id := d.uvarint()
		addr := string(d.bytes())
		if d.err != nil {
			break
		}
		sr.Conf = append(sr.Conf, ConfChange{Type: typ, NodeID: id, Address: addr})
	}
	if d.err != nil {
		return SnapshotRecord{}, d.err
	}
	return sr, nil
}

// EncodeMessage serializes a protocol message. The field order is fixed per
// message type, so older decoders fail loudly instead of reading garbage.
func EncodeMessage(m Message) []byte {
	var e encoder
	e.u8(uint8(m.Type))
	e.uvarint(m.To)
	e.uvarint(m.From)
	e.uvarint(m.Term)
	if m.PreVote {
		e.u8(1)
	} else {
		e.u8(0)
	}
	switch m.Type {
	case MsgRequestVote:
		e.uvarint(m.LastIndex)
		e.uvarint(m.LastTerm)
	case MsgRequestVoteResp:
		e.uvarint(m.Index)
		if m.Reject {
			e.u8(1)
		} else {
			e.u8(0)
		}
	case MsgAppend:
		e.uvarint(m.PrevIndex)
		e.uvarint(m.PrevTerm)
		e.uvarint(m.Commit)
		e.uvarint(uint64(len(m.Entries)))
		for i := range m.Entries {
			e.b = EncodeEntry(e.b, m.Entries[i])
		}
	case MsgAppendResp:
		e.uvarint(m.Index)
		if m.Reject {
			e.u8(1)
		} else {
			e.u8(0)
		}
	case MsgInstallSnapshot:
		e.uvarint(m.Index)
		e.uvarint(m.SnapTerm)
		e.uvarint(m.Offset)
		e.bytes(m.Data)
		if m.Done {
			e.u8(1)
		} else {
			e.u8(0)
		}
		e.uvarint(uint64(len(m.Conf)))
		for _, cc := range m.Conf {
			e.b = append(e.b, EncodeConfChange(cc)...)
		}
	case MsgInstallSnapshotResp:
		e.uvarint(m.Index)
		e.uvarint(m.SnapTerm)
		e.uvarint(m.Offset)
	case MsgReadIndex:
		e.uvarint(m.Index)
	case MsgReadIndexResp:
		e.uvarint(m.Index)
	}
	return e.b
}

// DecodeMessage parses a protocol message.
func DecodeMessage(b []byte) (Message, error) {
	d := decoder{b: b}
	var m Message
	m.Type = MsgType(d.u8())
	m.To = d.uvarint()
	m.From = d.uvarint()
	m.Term = d.uvarint()
	m.PreVote = d.u8() == 1
	if d.err != nil {
		return Message{}, d.err
	}
	switch m.Type {
	case MsgRequestVote:
		m.LastIndex = d.uvarint()
		m.LastTerm = d.uvarint()
	case MsgRequestVoteResp:
		m.Index = d.uvarint()
		m.Reject = d.u8() == 1
	case MsgAppend:
		m.PrevIndex = d.uvarint()
		m.PrevTerm = d.uvarint()
		m.Commit = d.uvarint()
		n := d.uvarint()
		if d.err != nil {
			return Message{}, d.err
		}
		if n > uint64(len(d.b)) {
			return Message{}, ErrMalformed
		}
		for i := uint64(0); i < n && d.err == nil; i++ {
			idx := d.uvarint()
			term := d.uvarint()
			typ := d.u8()
			data := d.bytes()
			if d.err != nil {
				break
			}
			if len(data) > MaxEntryData {
				return Message{}, ErrTooLarge
			}
			m.Entries = append(m.Entries, Entry{Index: idx, Term: term, Type: EntryType(typ), Data: data})
		}
	case MsgAppendResp:
		m.Index = d.uvarint()
		m.Reject = d.u8() == 1
	case MsgInstallSnapshot:
		m.Index = d.uvarint()
		m.SnapTerm = d.uvarint()
		m.Offset = d.uvarint()
		m.Data = d.bytes()
		m.Done = d.u8() == 1
		nc := d.uvarint()
		if d.err != nil {
			return Message{}, d.err
		}
		if nc > uint64(len(d.b)) {
			return Message{}, ErrMalformed
		}
		for i := uint64(0); i < nc && d.err == nil; i++ {
			typ := ConfChangeType(d.u8())
			id := d.uvarint()
			addr := string(d.bytes())
			if d.err != nil {
				break
			}
			m.Conf = append(m.Conf, ConfChange{Type: typ, NodeID: id, Address: addr})
		}
	case MsgInstallSnapshotResp:
		m.Index = d.uvarint()
		m.SnapTerm = d.uvarint()
		m.Offset = d.uvarint()
	case MsgReadIndex:
		m.Index = d.uvarint()
	case MsgReadIndexResp:
		m.Index = d.uvarint()
	default:
		return Message{}, ErrMalformed
	}
	if d.err != nil {
		return Message{}, d.err
	}
	if len(d.b) != 0 {
		return Message{}, ErrMalformed
	}
	return m, nil
}
