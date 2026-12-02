// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package wal implements a segmented append-only log with per-record
// checksums and pluggable fsync policies. Raft stores its term, vote, and
// log entries here. A MANIFEST file lists the live segments and the valid
// extent of the active one, so a crash between a truncation and a file
// delete cannot resurrect dropped records.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RecordType tags a record so the replayer can route it.
type RecordType uint8

const (
	// RecHardState stores a raftpb.HardState payload.
	RecHardState RecordType = 1
	// RecEntry stores one encoded raftpb.Entry.
	RecEntry RecordType = 2
	// RecSnapshot stores a raftpb.SnapshotRecord payload and marks the
	// logical head of a compacted log.
	RecSnapshot RecordType = 3
)

// SyncPolicy decides when appended bytes reach stable storage.
type SyncPolicy int

const (
	// SyncAlways fsyncs after every batch. Durable, and the slowest.
	SyncAlways SyncPolicy = iota
	// SyncInterval fsyncs on a background timer. A crash can lose the
	// records written since the last tick.
	SyncInterval
	// SyncNever never fsyncs. Data survives a process crash because the
	// page cache keeps it, but not a host crash.
	SyncNever
)

// String implements fmt.Stringer for logging and INFO output.
func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncInterval:
		return "interval"
	case SyncNever:
		return "never"
	default:
		return "unknown"
	}
}

// ParseSyncPolicy maps a flag string to a SyncPolicy.
func ParseSyncPolicy(s string) (SyncPolicy, error) {
	switch strings.ToLower(s) {
	case "always":
		return SyncAlways, nil
	case "interval":
		return SyncInterval, nil
	case "never":
		return SyncNever, nil
	default:
		return 0, fmt.Errorf("wal: unknown sync policy %q", s)
	}
}

// Options configures a Log.
type Options struct {
	// MaxSegmentBytes rolls a new segment once the active one reaches
	// this size. Zero means 64 MiB.
	MaxSegmentBytes int64
	// SyncPolicy selects the durability mode. Zero value is SyncAlways.
	SyncPolicy SyncPolicy
	// SyncInterval controls the interval policy. Zero means 20ms.
	SyncInterval time.Duration
	// MaxRecordBytes caps a single record payload. Zero means 64 MiB.
	MaxRecordBytes int
}

func (o Options) withDefaults() Options {
	if o.MaxSegmentBytes <= 0 {
		o.MaxSegmentBytes = 64 << 20
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 20 * time.Millisecond
	}
	if o.MaxRecordBytes <= 0 {
		o.MaxRecordBytes = 64 << 20
	}
	return o
}

// Pos identifies a record: its segment sequence and byte offset.
type Pos struct {
	Seg uint64
	Off int64
}

// Valid reports whether the position refers to a record.
func (p Pos) Valid() bool { return p.Seg > 0 }

// Record is one decoded WAL record.
type Record struct {
	Type    RecordType
	Payload []byte
	Pos     Pos
}

var (
	segHeader   = []byte("RKWALv1\n")
	manifestHdr = []byte("RKMANV2\n")
	crcTable    = crc32.MakeTable(crc32.Castagnoli)

	// ErrClosed is returned by operations on a closed log.
	ErrClosed = errors.New("wal: log is closed")
	// ErrNotFound is returned when a position no longer exists.
	ErrNotFound = errors.New("wal: record position not found")
	// ErrCorrupt reports an unrecoverable on-disk inconsistency.
	ErrCorrupt = errors.New("wal: corrupt segment")
)

type segment struct {
	seq  uint64
	path string
	f    *os.File
	w    *bufio.Writer
	size int64
}

type Log struct {
	mu     sync.Mutex
	dir    string
	opts   Options
	segs   []*segment
	active *segment

	// boundedOffset is the manifest's recorded end for the active segment,
	// or -1 when the active segment extends to EOF.
	boundedOffset int64

	closed   bool
	stopSync chan struct{}
	doneSync chan struct{}
	syncErr  error
}

// Open recovers or creates a log in dir.
func Open(dir string, opts Options) (*Log, error) {
	opts = opts.withDefaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: create dir: %w", err)
	}
	l := &Log{
		dir:           dir,
		opts:          opts,
		boundedOffset: -1,
		stopSync:      make(chan struct{}),
		doneSync:      make(chan struct{}),
	}
	if err := l.recover(); err != nil {
		return nil, err
	}
	if opts.SyncPolicy == SyncInterval {
		go l.syncLoop()
	}
	return l, nil
}

// Dir returns the log directory.
func (l *Log) Dir() string { return l.dir }

func (l *Log) recover() error {
	if stale, _ := filepath.Glob(filepath.Join(l.dir, "*.seg.tmp")); len(stale) > 0 {
		for _, p := range stale {
			os.Remove(p)
		}
	}
	names, err := filepath.Glob(filepath.Join(l.dir, "wal-*.seg"))
	if err != nil {
		return fmt.Errorf("wal: list segments: %w", err)
	}
	bySeq := map[uint64]string{}
	for _, name := range names {
		seq, err := parseSegName(name)
		if err != nil {
			continue
		}
		bySeq[seq] = name
	}
	manifest, err := readManifest(l.dir)
	if err != nil {
		return err
	}
	live := manifest.Segs
	if len(live) == 0 {
		// No manifest: adopt every segment in sequence order. This
		// covers a crash between creating the first segment and
		// writing the manifest.
		for seq := range bySeq {
			live = append(live, seq)
		}
		sort.Slice(live, func(i, j int) bool { return live[i] < live[j] })
		if n := len(live); n > 0 {
			manifest.Active = live[n-1]
			manifest.Offset = -1
		}
	}
	for seq, path := range bySeq {
		if !containsSeq(live, seq) {
			os.Remove(path)
		}
	}
	for _, seq := range live {
		path, ok := bySeq[seq]
		if !ok {
			return fmt.Errorf("wal: %w: manifest lists missing segment %d", ErrCorrupt, seq)
		}
		l.segs = append(l.segs, &segment{seq: seq, path: path})
	}
	l.boundedOffset = manifest.Offset

	if n := len(l.segs); n > 0 && l.segs[n-1].seq == manifest.Active {
		act := l.segs[n-1]
		if err := l.activateSegment(act); err != nil {
			return err
		}
	} else {
		if err := l.rollLocked(); err != nil {
			return err
		}
	}
	for _, s := range l.segs {
		if s == l.active {
			continue
		}
		if err := validateSegment(s.path, l.opts.MaxRecordBytes); err != nil {
			return fmt.Errorf("wal: segment %s: %w", s.path, err)
		}
	}
	return nil
}

// activateSegment opens the active segment read-write, applies the
// manifest bound, and positions the file offset for appends.
func (l *Log) activateSegment(s *segment) error {
	if s.f != nil {
		s.f.Close()
		s.f = nil
	}
	f, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: open active segment: %w", err)
	}
	s.f = f
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("wal: stat active segment: %w", err)
	}
	if st.Size() < int64(len(segHeader)) {
		if err := f.Truncate(0); err != nil {
			return fmt.Errorf("wal: truncate empty segment: %w", err)
		}
		if _, err := f.WriteAt(segHeader, 0); err != nil {
			return fmt.Errorf("wal: write segment header: %w", err)
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("wal: sync segment header: %w", err)
		}
		s.size = int64(len(segHeader))
		l.boundedOffset = -1
	} else {
		hdr := make([]byte, len(segHeader))
		if _, err := f.ReadAt(hdr, 0); err != nil {
			return fmt.Errorf("wal: read segment header: %w", err)
		}
		if string(hdr) != string(segHeader) {
			return fmt.Errorf("wal: segment %s: bad header", s.path)
		}
		if l.boundedOffset >= 0 {
			if l.boundedOffset < int64(len(segHeader)) {
				l.boundedOffset = int64(len(segHeader))
			}
			if st.Size() > l.boundedOffset {
				if err := f.Truncate(l.boundedOffset); err != nil {
					return fmt.Errorf("wal: apply manifest bound: %w", err)
				}
				if err := f.Sync(); err != nil {
					return fmt.Errorf("wal: sync manifest bound: %w", err)
				}
			}
			s.size = l.boundedOffset
		} else {
			s.size = st.Size()
		}
	}
	if _, err := f.Seek(s.size, io.SeekStart); err != nil {
		return fmt.Errorf("wal: seek active segment: %w", err)
	}
	s.w = bufio.NewWriterSize(f, 1<<20)
	l.active = s
	return nil
}

// rollLocked creates the next segment and makes it active. The caller holds
// l.mu. The manifest is updated before any record reaches the new file, so
// a crash cannot hide acknowledged writes.
func (l *Log) rollLocked() error {
	if l.active != nil {
		if err := l.active.w.Flush(); err != nil {
			return fmt.Errorf("wal: flush before roll: %w", err)
		}
		if err := l.active.f.Sync(); err != nil {
			return fmt.Errorf("wal: sync before roll: %w", err)
		}
	}
	seq := uint64(1)
	if n := len(l.segs); n > 0 {
		seq = l.segs[n-1].seq + 1
	}
	path := filepath.Join(l.dir, segName(seq))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: create segment: %w", err)
	}
	if _, err := f.Write(segHeader); err != nil {
		f.Close()
		return fmt.Errorf("wal: write segment header: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("wal: sync segment header: %w", err)
	}
	live := make([]uint64, 0, len(l.segs)+1)
	for _, s := range l.segs {
		live = append(live, s.seq)
	}
	live = append(live, seq)
	if err := writeManifest(l.dir, seq, -1, live); err != nil {
		f.Close()
		return err
	}
	s := &segment{seq: seq, path: path, f: f, size: int64(len(segHeader))}
	s.w = bufio.NewWriterSize(f, 1<<20)
	l.segs = append(l.segs, s)
	l.active = s
	l.boundedOffset = -1
	return nil
}

// Append writes one record and returns its position.
func (l *Log) Append(t RecordType, payload []byte) (Pos, error) {
	poss, err := l.AppendBatch(t, [][]byte{payload})
	if err != nil {
		return Pos{}, err
	}
	return poss[0], nil
}

// AppendBatch writes a batch of records under one lock acquisition and one
// fsync. Batching is what makes the always policy usable under load.
func (l *Log) AppendBatch(t RecordType, payloads [][]byte) ([]Pos, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrClosed
	}
	if l.syncErr != nil {
		return nil, l.syncErr
	}
	for _, p := range payloads {
		if len(p) > l.opts.MaxRecordBytes {
			return nil, fmt.Errorf("wal: record of %d bytes exceeds limit %d", len(p), l.opts.MaxRecordBytes)
		}
	}
	poss := make([]Pos, 0, len(payloads))
	for _, p := range payloads {
		if l.active.size >= l.opts.MaxSegmentBytes {
			if err := l.rollLocked(); err != nil {
				return poss, err
			}
		}
		pos := Pos{Seg: l.active.seq, Off: l.active.size}
		n, err := writeRecord(l.active.w, t, p)
		if err != nil {
			return poss, fmt.Errorf("wal: append record: %w", err)
		}
		l.active.size += n
		poss = append(poss, pos)
	}
	if l.opts.SyncPolicy == SyncAlways {
		if err := l.syncActiveLocked(); err != nil {
			return poss, err
		}
	}
	return poss, nil
}

func (l *Log) syncActiveLocked() error {
	if l.active == nil {
		return nil
	}
	if err := l.active.w.Flush(); err != nil {
		l.syncErr = fmt.Errorf("wal: flush: %w", err)
		return l.syncErr
	}
	if err := l.active.f.Sync(); err != nil {
		l.syncErr = fmt.Errorf("wal: fsync: %w", err)
		return l.syncErr
	}
	return nil
}

func (l *Log) syncLoop() {
	defer close(l.doneSync)
	t := time.NewTicker(l.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-l.stopSync:
			return
		case <-t.C:
			l.mu.Lock()
			if !l.closed {
				_ = l.syncActiveLocked()
			}
			l.mu.Unlock()
		}
	}
}

// Replay feeds every valid record to fn in log order. It stops at the first
// torn or corrupt record and truncates there, which is the crash recovery
// path.
func (l *Log) Replay(fn func(Record) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	for i, s := range l.segs {
		last := i == len(l.segs)-1
		if err := l.replaySegment(s, last, fn); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) replaySegment(s *segment, last bool, fn func(Record) error) error {
	f, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("wal: open %s: %w", s.path, err)
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	if _, err := io.ReadFull(r, make([]byte, len(segHeader))); err != nil {
		return fmt.Errorf("wal: read header of %s: %w", s.path, err)
	}
	off := int64(len(segHeader))
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return l.tornAt(s, off, last)
			}
			return fmt.Errorf("wal: read record header: %w", err)
		}
		n := int64(binary.LittleEndian.Uint32(hdr[0:4]))
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n > int64(l.opts.MaxRecordBytes) {
			return l.tornAt(s, off, last)
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return l.tornAt(s, off, last)
			}
			return fmt.Errorf("wal: read record payload: %w", err)
		}
		if crc32.Checksum(body, crcTable) != sum {
			return l.tornAt(s, off, last)
		}
		if n == 0 {
			return l.tornAt(s, off, last)
		}
		rec := Record{Type: RecordType(body[0]), Payload: body[1:], Pos: Pos{Seg: s.seq, Off: off}}
		if err := fn(rec); err != nil {
			return err
		}
		off += int64(len(hdr)) + n
		if off > s.size {
			s.size = off
		}
	}
}

// tornAt handles the first invalid byte in a segment. Only the last segment
// may be torn; a bad record in an earlier segment is corruption that no
// manifest bound can explain.
func (l *Log) tornAt(s *segment, off int64, last bool) error {
	if !last {
		return fmt.Errorf("wal: segment %s: %w", s.path, ErrCorrupt)
	}
	return l.truncateAt(s, off, last)
}

// truncateAt cuts a segment at off, the first invalid byte.
func (l *Log) truncateAt(s *segment, off int64, last bool) error {
	if s.f == nil {
		f, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
		if err != nil {
			return fmt.Errorf("wal: reopen %s: %w", s.path, err)
		}
		s.f = f
	}
	st, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("wal: stat %s: %w", s.path, err)
	}
	if st.Size() > off {
		if err := s.f.Truncate(off); err != nil {
			return fmt.Errorf("wal: truncate %s: %w", s.path, err)
		}
		if err := s.f.Sync(); err != nil {
			return fmt.Errorf("wal: sync truncation: %w", err)
		}
	}
	if _, err := s.f.Seek(off, io.SeekStart); err != nil {
		return fmt.Errorf("wal: seek after truncation: %w", err)
	}
	s.w = bufio.NewWriterSize(s.f, 1<<20)
	s.size = off
	return nil
}

// TruncateTail drops the record at pos and everything after it. The
// manifest records the bound first so a crash mid-operation reads the same
// logical log.
func (l *Log) TruncateTail(pos Pos) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	idx := l.segIndex(pos.Seg)
	if idx < 0 {
		return ErrNotFound
	}
	s := l.segs[idx]
	if pos.Off < int64(len(segHeader)) {
		return fmt.Errorf("wal: position %v precedes first record", pos)
	}
	live := make([]uint64, 0, idx+1)
	for i := 0; i <= idx; i++ {
		live = append(live, l.segs[i].seq)
	}
	if err := writeManifest(l.dir, s.seq, pos.Off, live); err != nil {
		return err
	}
	l.boundedOffset = pos.Off
	for i := idx + 1; i < len(l.segs); i++ {
		l.segs[i].w.Flush()
		l.segs[i].f.Close()
		os.Remove(l.segs[i].path)
	}
	l.segs = l.segs[:idx+1]
	l.active = s
	if err := l.activateSegment(s); err != nil {
		return err
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}
	// The bound has done its job once the files match it. Clear it so
	// later appends are not clipped by a stale bound after a crash.
	return writeManifest(l.dir, s.seq, -1, live)
}

// RewriteHead drops every record up to and including pos and writes head
// records in their place, followed by the surviving tail. The rewrite lands
// in a fresh segment that replaces the old ones atomically.
func (l *Log) RewriteHead(pos Pos, head []Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	idx := l.segIndex(pos.Seg)
	if idx < 0 {
		return ErrNotFound
	}
	s := l.segs[idx]
	// The tail is read back from disk, so buffered appends have to land
	// before the scan; otherwise the last records are invisible or short.
	if err := l.active.w.Flush(); err != nil {
		return fmt.Errorf("wal: flush before rewrite: %w", err)
	}
	tailStart, err := recordEnd(s.path, pos.Off, l.opts.MaxRecordBytes)
	if err != nil {
		return err
	}
	seq := l.segs[len(l.segs)-1].seq + 1
	tmp := filepath.Join(l.dir, segName(seq)+".tmp")
	dst := filepath.Join(l.dir, segName(seq))
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("wal: create rewrite: %w", err)
	}
	w := bufio.NewWriterSize(out, 1<<20)
	cleanup := func() {
		w.Flush()
		out.Close()
		os.Remove(tmp)
	}
	if _, err := w.Write(segHeader); err != nil {
		cleanup()
		return fmt.Errorf("wal: write rewrite header: %w", err)
	}
	for _, rec := range head {
		if _, err := writeRecord(w, rec.Type, rec.Payload); err != nil {
			cleanup()
			return fmt.Errorf("wal: write head record: %w", err)
		}
	}
	if err := copyRange(w, s.path, tailStart); err != nil {
		cleanup()
		return err
	}
	for i := idx + 1; i < len(l.segs); i++ {
		if err := copyRange(w, l.segs[i].path, int64(len(segHeader))); err != nil {
			cleanup()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		cleanup()
		return fmt.Errorf("wal: flush rewrite: %w", err)
	}
	if err := out.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("wal: sync rewrite: %w", err)
	}
	if err := out.Close(); err != nil {
		cleanup()
		return fmt.Errorf("wal: close rewrite: %w", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		return fmt.Errorf("wal: publish rewrite: %w", err)
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}
	if err := writeManifest(l.dir, seq, -1, []uint64{seq}); err != nil {
		return err
	}
	for _, old := range l.segs {
		if old.w != nil {
			old.w.Flush()
		}
		if old.f != nil {
			old.f.Close()
		}
		os.Remove(old.path)
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}
	f, err := os.OpenFile(dst, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: reopen rewritten segment: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("wal: stat rewritten segment: %w", err)
	}
	if _, err := f.Seek(st.Size(), io.SeekStart); err != nil {
		return fmt.Errorf("wal: seek rewritten segment: %w", err)
	}
	ns := &segment{seq: seq, path: dst, f: f, size: st.Size()}
	ns.w = bufio.NewWriterSize(f, 1<<20)
	l.segs = []*segment{ns}
	l.active = ns
	l.boundedOffset = -1
	return nil
}

func (l *Log) segIndex(seq uint64) int {
	for i, s := range l.segs {
		if s.seq == seq {
			return i
		}
	}
	return -1
}

// Sync flushes and fsyncs the active segment regardless of policy.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.syncActiveLocked()
}

// Close flushes, syncs unless the policy is never, and closes the files.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.stopSync)
	var err error
	if l.opts.SyncPolicy != SyncNever {
		err = l.syncActiveLocked()
	}
	for _, s := range l.segs {
		if s.w != nil {
			s.w.Flush()
		}
		if s.f != nil {
			if cerr := s.f.Close(); err == nil {
				err = cerr
			}
		}
	}
	l.mu.Unlock()
	if l.opts.SyncPolicy == SyncInterval {
		<-l.doneSync
	}
	return err
}

// Size returns the bytes consumed by all segment files.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

type manifest struct {
	Active uint64
	Offset int64
	Segs   []uint64
}

func writeManifest(dir string, active uint64, offset int64, segs []uint64) error {
	buf := append([]byte(nil), manifestHdr...)
	buf = binary.LittleEndian.AppendUint64(buf, active)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(offset))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(segs)))
	for _, s := range segs {
		buf = binary.LittleEndian.AppendUint64(buf, s)
	}
	tmp := filepath.Join(dir, "MANIFEST.tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("wal: write manifest: %w", err)
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return fmt.Errorf("wal: write manifest: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("wal: sync manifest: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("wal: close manifest: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, "MANIFEST")); err != nil {
		return fmt.Errorf("wal: rename manifest: %w", err)
	}
	return syncDir(dir)
}

func readManifest(dir string) (manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, "MANIFEST"))
	if errors.Is(err, os.ErrNotExist) {
		return manifest{Offset: -1}, nil
	}
	if err != nil {
		return manifest{}, fmt.Errorf("wal: read manifest: %w", err)
	}
	if len(b) < len(manifestHdr)+24 || string(b[:len(manifestHdr)]) != string(manifestHdr) {
		return manifest{}, fmt.Errorf("wal: %w: bad manifest", ErrCorrupt)
	}
	var m manifest
	m.Active = binary.LittleEndian.Uint64(b[8:])
	m.Offset = int64(binary.LittleEndian.Uint64(b[16:]))
	n := binary.LittleEndian.Uint64(b[24:])
	if len(b) != 32+int(n)*8 {
		return manifest{}, fmt.Errorf("wal: %w: bad manifest length", ErrCorrupt)
	}
	for i := uint64(0); i < n; i++ {
		m.Segs = append(m.Segs, binary.LittleEndian.Uint64(b[32+i*8:]))
	}
	return m, nil
}

func writeRecord(w *bufio.Writer, t RecordType, payload []byte) (int64, error) {
	body := make([]byte, 0, len(payload)+1)
	body = append(body, byte(t))
	body = append(body, payload...)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(body, crcTable))
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	if _, err := w.Write(body); err != nil {
		return 0, err
	}
	return int64(len(hdr)) + int64(len(body)), nil
}

// recordEnd scans a segment to find where the record at pos ends.
func recordEnd(path string, off int64, maxRecord int) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("wal: open %s: %w", path, err)
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	if _, err := io.ReadFull(r, make([]byte, len(segHeader))); err != nil {
		return 0, fmt.Errorf("wal: read header of %s: %w", path, err)
	}
	cur := int64(len(segHeader))
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, fmt.Errorf("wal: %w: no record at offset %d in %s", ErrNotFound, off, path)
			}
			return 0, fmt.Errorf("wal: scan %s: %w", path, err)
		}
		n := int64(binary.LittleEndian.Uint32(hdr[0:4]))
		if n > int64(maxRecord) {
			return 0, fmt.Errorf("wal: %w: oversized record at %d", ErrCorrupt, cur)
		}
		if cur == off {
			return cur + int64(len(hdr)) + n, nil
		}
		if _, err := io.CopyN(io.Discard, r, n); err != nil {
			return 0, fmt.Errorf("wal: scan %s: %w", path, err)
		}
		cur += int64(len(hdr)) + n
	}
}

// copyRange appends bytes [from, EOF) of a segment file to w.
func copyRange(w *bufio.Writer, path string, from int64) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("wal: open %s for copy: %w", path, err)
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return fmt.Errorf("wal: seek %s: %w", path, err)
	}
	if _, err := io.Copy(w, f); err != nil {
		return fmt.Errorf("wal: copy %s: %w", path, err)
	}
	return nil
}

func validateSegment(path string, maxRecord int) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	hdr := make([]byte, len(segHeader))
	if _, err := io.ReadFull(r, hdr); err != nil {
		return fmt.Errorf("%w: short header", ErrCorrupt)
	}
	if string(hdr) != string(segHeader) {
		return fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	var rh [8]byte
	for {
		if _, err := io.ReadFull(r, rh[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("%w: torn header", ErrCorrupt)
		}
		n := binary.LittleEndian.Uint32(rh[0:4])
		sum := binary.LittleEndian.Uint32(rh[4:8])
		if int64(n) > int64(maxRecord) {
			return fmt.Errorf("%w: oversized record", ErrCorrupt)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return fmt.Errorf("%w: torn payload", ErrCorrupt)
		}
		if crc32.Checksum(payload, crcTable) != sum {
			return fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
		}
	}
}

func segName(seq uint64) string { return fmt.Sprintf("wal-%016d.seg", seq) }

func parseSegName(path string) (uint64, error) {
	base := filepath.Base(path)
	if !strings.HasPrefix(base, "wal-") || !strings.HasSuffix(base, ".seg") {
		return 0, fmt.Errorf("wal: bad segment name %q", base)
	}
	return strconv.ParseUint(base[4:len(base)-4], 10, 64)
}

func containsSeq(seqs []uint64, seq uint64) bool {
	for _, s := range seqs {
		if s == seq {
			return true
		}
	}
	return false
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("wal: fsync dir: %w", err)
	}
	return nil
}
