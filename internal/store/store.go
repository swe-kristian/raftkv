// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package store implements the replicated key-value state machine: a
// copy-on-write B-tree keyed by byte strings with per-key TTL support, plus
// snapshot serialization for Raft log compaction.
package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"time"
)

// Value is a stored value with an optional expiry deadline.
type Value struct {
	Data []byte
	// ExpiresAt is a unix nanosecond timestamp. Zero means no expiry.
	ExpiresAt int64
}

// Expired reports whether the value's deadline has passed at now.
func (v Value) Expired(now int64) bool {
	return v.ExpiresAt != 0 && now >= v.ExpiresAt
}

// ErrCorrupt reports a snapshot that failed its checksum or framing.
var ErrCorrupt = errors.New("store: corrupt snapshot")

var snapMagic = []byte("RKSNAP1\n")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Store is a B-tree keyed store. Reads take a read lock; the Raft apply
// loop is the only writer in practice, which keeps write contention at
// zero.
type Store struct {
	mu   sync.RWMutex
	root *node
	live int
	// cursor is the key where the next expiry sweep resumes.
	cursor []byte
}

// New returns an empty store.
func New() *Store {
	return &Store{}
}

// Now is the clock used for expiry checks. Tests replace it.
var Now = time.Now

func nowNanos() int64 { return Now().UnixNano() }

// Get returns a copy of the value for key. Expired keys read as missing.
func (s *Store) Get(key []byte) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.root == nil {
		return nil, false
	}
	v, ok := s.root.get(key)
	if !ok || v.Expired(nowNanos()) {
		return nil, false
	}
	return v.Data, true
}

// GetWithTTL returns the value and its remaining TTL. The second result is
// false when the key is absent or expired.
func (s *Store) GetWithTTL(key []byte) ([]byte, time.Duration, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.root == nil {
		return nil, 0, false
	}
	v, ok := s.root.get(key)
	if !ok {
		return nil, 0, false
	}
	now := nowNanos()
	if v.Expired(now) {
		return nil, 0, false
	}
	if v.ExpiresAt == 0 {
		return v.Data, 0, true
	}
	return v.Data, time.Until(time.Unix(0, v.ExpiresAt)), true
}

// Set stores value under key. A zero ttl means no expiry.
func (s *Store) Set(key, value []byte, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var expires int64
	if ttl > 0 {
		expires = nowNanos() + int64(ttl)
	}
	s.set(item{key: append([]byte(nil), key...), value: Value{
		Data:      append([]byte(nil), value...),
		ExpiresAt: expires,
	}})
}

func (s *Store) set(it item) {
	if s.root == nil {
		s.root = &node{leaf: true, items: []item{it}}
		s.live++
		return
	}
	if s.root.getExisting(it.key) {
		s.root.insertNonFull(it)
		return
	}
	if len(s.root.items) == maxItems {
		newRoot := &node{children: []*node{s.root}}
		newRoot.split(0)
		s.root = newRoot
	}
	s.root.insertNonFull(it)
	s.live++
}

// Update transforms the live value under key under one lock, so a read-modify-
// write such as INCR cannot interleave with another writer. fn sees the current
// value and whether it exists; an expired key reads as absent but is replaced
// in place. A returned error leaves the store untouched and is passed through
// so the apply loop can report it to the client that proposed the command.
func (s *Store) Update(key []byte, fn func(v Value, ok bool) (Value, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cur Value
	ok := false
	if s.root != nil {
		if v, found := s.root.get(key); found && !v.Expired(nowNanos()) {
			cur, ok = v, true
		}
	}
	next, err := fn(cur, ok)
	if err != nil {
		return err
	}
	s.set(item{key: append([]byte(nil), key...), value: Value{
		Data:      append([]byte(nil), next.Data...),
		ExpiresAt: next.ExpiresAt,
	}})
	return nil
}

// getExisting reports whether the key is present, expired or not.
func (n *node) getExisting(key []byte) bool {
	for {
		i, found := n.search(key)
		if found {
			return true
		}
		if n.leaf {
			return false
		}
		n = n.children[i]
	}
}

// Delete removes key and reports whether a live value was removed.
func (s *Store) Delete(key []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root == nil {
		return false
	}
	v, ok := s.root.get(key)
	if !ok {
		return false
	}
	live := !v.Expired(nowNanos())
	if s.root.del(key) {
		if len(s.root.items) == 0 && !s.root.leaf {
			s.root = s.root.children[0]
		}
		if len(s.root.items) == 0 && s.root.leaf {
			s.root = nil
		}
		if live {
			s.live--
		}
		return live
	}
	return false
}

// Expire sets a TTL on an existing live key.
func (s *Store) Expire(key []byte, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root == nil || ttl <= 0 {
		return false
	}
	v, ok := s.root.get(key)
	if !ok || v.Expired(nowNanos()) {
		return false
	}
	v.ExpiresAt = nowNanos() + int64(ttl)
	s.root.insertNonFull(item{key: append([]byte(nil), key...), value: v})
	return true
}

// Persist removes the TTL from an existing live key.
func (s *Store) Persist(key []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root == nil {
		return false
	}
	v, ok := s.root.get(key)
	if !ok || v.Expired(nowNanos()) {
		return false
	}
	if v.ExpiresAt == 0 {
		return true
	}
	v.ExpiresAt = 0
	s.root.insertNonFull(item{key: append([]byte(nil), key...), value: v})
	return true
}

// TTL returns the remaining time before the key expires. The second result
// is false when the key is absent, expired, or has no TTL.
func (s *Store) TTL(key []byte) (time.Duration, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.root == nil {
		return 0, false
	}
	v, ok := s.root.get(key)
	if !ok || v.ExpiresAt == 0 || v.Expired(nowNanos()) {
		return 0, false
	}
	return time.Unix(0, v.ExpiresAt).Sub(time.Unix(0, nowNanos())), true
}

// Exists counts how many of the keys are present and not expired.
func (s *Store) Exists(keys ...[]byte) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := nowNanos()
	n := 0
	for _, k := range keys {
		if s.root == nil {
			continue
		}
		if v, ok := s.root.get(k); ok && !v.Expired(now) {
			n++
		}
	}
	return n
}

// Type returns "string" for a live key and "none" otherwise. Raftkv stores
// only byte strings, so this is the only possible pair.
func (s *Store) Type(key []byte) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.root == nil {
		return "none"
	}
	if v, ok := s.root.get(key); ok && !v.Expired(nowNanos()) {
		return "string"
	}
	return "none"
}

// Keys returns up to limit live keys matching the glob pattern, in key
// order. A zero limit means no bound.
func (s *Store) Keys(pattern string, limit int) [][]byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var keys [][]byte
	now := nowNanos()
	if s.root == nil {
		return keys
	}
	s.root.walk(func(it item) bool {
		if it.value.Expired(now) {
			return true
		}
		if Match([]byte(pattern), it.key) {
			keys = append(keys, append([]byte(nil), it.key...))
			if limit > 0 && len(keys) >= limit {
				return false
			}
		}
		return true
	})
	return keys
}

// DBSize returns the number of live keys. Keys whose TTL passed since the
// last sweep are still counted until a read or a sweep collects them.
func (s *Store) DBSize() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.live
}

// Flush removes every key.
func (s *Store) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.root = nil
	s.live = 0
	s.cursor = nil
}

// SweepExpired removes up to limit expired keys, resuming from the previous
// sweep's position. It returns how many keys it removed.
func (s *Store) SweepExpired(limit int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root == nil || limit <= 0 {
		return 0
	}
	now := nowNanos()
	var doomed [][]byte
	visited := 0
	s.root.walkFrom(s.cursor, func(it item) bool {
		visited++
		if it.value.Expired(now) {
			doomed = append(doomed, append([]byte(nil), it.key...))
			if len(doomed) >= limit {
				return false
			}
		}
		return visited < limit*4
	})
	for _, k := range doomed {
		if s.root != nil && s.root.del(k) {
			s.live--
		}
	}
	if s.root != nil {
		if len(s.root.items) == 0 && !s.root.leaf {
			s.root = s.root.children[0]
		}
		if len(s.root.items) == 0 && s.root.leaf {
			s.root = nil
		}
	}
	if len(doomed) > 0 {
		s.cursor = append(s.cursor[:0], doomed[len(doomed)-1]...)
	} else {
		s.cursor = nil
	}
	return len(doomed)
}

// Snapshot writes every live key to w, followed by a CRC32C of the whole
// payload. Expired keys are skipped so a restore never resurrects them.
func (s *Store) Snapshot(w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := crc32.New(crcTable)
	bw := bufio.NewWriterSize(io.MultiWriter(w, h), 1<<20)
	if _, err := bw.Write(snapMagic); err != nil {
		return err
	}
	now := nowNanos()
	var buf []byte
	var err error
	if s.root != nil {
		s.root.walk(func(it item) bool {
			if it.value.Expired(now) {
				return true
			}
			buf = buf[:0]
			buf = binary.AppendUvarint(buf, uint64(len(it.key)))
			buf = append(buf, it.key...)
			buf = binary.AppendUvarint(buf, uint64(len(it.value.Data)))
			buf = append(buf, it.value.Data...)
			buf = binary.AppendUvarint(buf, uint64(it.value.ExpiresAt))
			if _, werr := bw.Write(buf); werr != nil {
				err = werr
				return false
			}
			return true
		})
	}
	if err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	var sum [4]byte
	binary.LittleEndian.PutUint32(sum[:], h.Sum32())
	_, err = w.Write(sum[:])
	return err
}

// Restore replaces the store contents from a snapshot written by Snapshot.
func (s *Store) Restore(r io.Reader) error {
	payload, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("store: read snapshot: %w", err)
	}
	if len(payload) < len(snapMagic)+4 || string(payload[:len(snapMagic)]) != string(snapMagic) {
		return ErrCorrupt
	}
	body := payload[:len(payload)-4]
	want := binary.LittleEndian.Uint32(payload[len(payload)-4:])
	if crc32.Checksum(body, crcTable) != want {
		return fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	buf := body[len(snapMagic):]
	next := &Store{}
	for len(buf) > 0 {
		klen, n := binary.Uvarint(buf)
		if n <= 0 || klen > uint64(len(buf)) || klen > 1<<30 {
			return ErrCorrupt
		}
		buf = buf[n:]
		key := buf[:klen]
		buf = buf[klen:]
		vlen, n := binary.Uvarint(buf)
		if n <= 0 || vlen > uint64(len(buf)) || vlen > 1<<30 {
			return ErrCorrupt
		}
		buf = buf[n:]
		val := buf[:vlen]
		buf = buf[vlen:]
		exp, n := binary.Uvarint(buf)
		if n <= 0 {
			return ErrCorrupt
		}
		buf = buf[n:]
		next.set(item{key: append([]byte(nil), key...), value: Value{
			Data:      append([]byte(nil), val...),
			ExpiresAt: int64(exp),
		}})
	}
	s.mu.Lock()
	s.root = next.root
	s.live = next.live
	s.cursor = nil
	s.mu.Unlock()
	return nil
}
