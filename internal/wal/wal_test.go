// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func openTest(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func readAll(t *testing.T, l *Log) []Record {
	t.Helper()
	var recs []Record
	err := l.Replay(func(r Record) error {
		recs = append(recs, r)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return recs
}

func TestAppendReplay(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{})
	for i := 0; i < 100; i++ {
		if _, err := l.Append(RecEntry, []byte(fmt.Sprintf("entry-%d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if _, err := l.Append(RecHardState, []byte("hs")); err != nil {
		t.Fatalf("Append hardstate: %v", err)
	}
	recs := readAll(t, l)
	if len(recs) != 101 {
		t.Fatalf("got %d records, want 101", len(recs))
	}
	if recs[0].Type != RecEntry || string(recs[0].Payload) != "entry-0" {
		t.Fatalf("first record = %+v", recs[0])
	}
	if recs[100].Type != RecHardState {
		t.Fatalf("last record type = %v", recs[100].Type)
	}
}

func TestReopenRecoversRecords(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{})
	for i := 0; i < 10; i++ {
		l.Append(RecEntry, []byte{byte(i)})
	}
	l.Close()

	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	recs := readAll(t, l2)
	if len(recs) != 10 {
		t.Fatalf("got %d records after reopen, want 10", len(recs))
	}
	if _, err := l2.Append(RecEntry, []byte("after")); err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	l2.Close()
	l3, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	defer l3.Close()
	if recs = readAll(t, l3); len(recs) != 11 {
		t.Fatalf("got %d records, want 11", len(recs))
	}
}

func TestTornTailTruncated(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{})
	for i := 0; i < 5; i++ {
		l.Append(RecEntry, []byte(fmt.Sprintf("rec-%d", i)))
	}
	l.Close()

	// Append garbage that looks like a truncated record.
	seg, err := filepath.Glob(filepath.Join(dir, "wal-*.seg"))
	if err != nil || len(seg) != 1 {
		t.Fatalf("expected one segment, got %v (%v)", seg, err)
	}
	f, err := os.OpenFile(seg[0], os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{0x05, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 'x'})
	f.Close()

	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after torn write: %v", err)
	}
	defer l2.Close()
	recs := readAll(t, l2)
	if len(recs) != 5 {
		t.Fatalf("got %d records, want 5 (torn tail must be dropped)", len(recs))
	}
	if _, err := l2.Append(RecEntry, []byte("next")); err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
	recs = readAll(t, l2)
	if len(recs) != 6 || string(recs[5].Payload) != "next" {
		t.Fatalf("recovered log = %+v", recs)
	}
}

func TestCorruptRecordTruncated(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{})
	l.Append(RecEntry, []byte("one"))
	l.Append(RecEntry, []byte("two"))
	l.Close()
	seg, _ := filepath.Glob(filepath.Join(dir, "wal-*.seg"))
	b, err := os.ReadFile(seg[0])
	if err != nil {
		t.Fatal(err)
	}
	// Flip a payload byte of the second record.
	b[len(b)-1] ^= 0xff
	os.WriteFile(seg[0], b, 0o644)
	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	if recs := readAll(t, l2); len(recs) != 1 {
		t.Fatalf("got %d records, want 1", len(recs))
	}
}

func TestTruncateTail(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{})
	var poss []Pos
	for i := 0; i < 8; i++ {
		p, err := l.Append(RecEntry, []byte{byte(i)})
		if err != nil {
			t.Fatal(err)
		}
		poss = append(poss, p)
	}
	if err := l.TruncateTail(poss[4]); err != nil {
		t.Fatalf("TruncateTail: %v", err)
	}
	recs := readAll(t, l)
	if len(recs) != 4 {
		t.Fatalf("got %d records after truncate, want 4", len(recs))
	}
	if _, err := l.Append(RecEntry, []byte("renewed")); err != nil {
		t.Fatal(err)
	}
	l.Close()
	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	recs = readAll(t, l2)
	if len(recs) != 5 {
		t.Fatalf("got %d records after reopen, want 5", len(recs))
	}
	if !bytes.Equal(recs[4].Payload, []byte("renewed")) {
		t.Fatalf("record 5 = %q", recs[4].Payload)
	}
}

func TestRewriteHead(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{MaxSegmentBytes: 256})
	var poss []Pos
	for i := 0; i < 40; i++ {
		p, _ := l.Append(RecEntry, []byte(fmt.Sprintf("payload-%02d", i)))
		poss = append(poss, p)
	}
	if err := l.RewriteHead(poss[9], []Record{{Type: RecSnapshot, Payload: []byte("snap")}}); err != nil {
		t.Fatalf("RewriteHead: %v", err)
	}
	recs := readAll(t, l)
	if len(recs) != 31 {
		t.Fatalf("got %d records, want 31 (1 head + 30 tail)", len(recs))
	}
	if recs[0].Type != RecSnapshot || string(recs[0].Payload) != "snap" {
		t.Fatalf("head record = %+v", recs[0])
	}
	if string(recs[1].Payload) != "payload-10" {
		t.Fatalf("first tail record = %q", recs[1].Payload)
	}
	l.Close()
	l2, err := Open(dir, Options{MaxSegmentBytes: 256})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	if recs = readAll(t, l2); len(recs) != 31 {
		t.Fatalf("got %d records after reopen, want 31", len(recs))
	}
}

func TestSegmentRoll(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{MaxSegmentBytes: 128})
	for i := 0; i < 20; i++ {
		if _, err := l.Append(RecEntry, []byte(fmt.Sprintf("some-payload-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if recs := readAll(t, l); len(recs) != 20 {
		t.Fatalf("got %d records, want 20", len(recs))
	}
	files, _ := filepath.Glob(filepath.Join(dir, "wal-*.seg"))
	if len(files) < 2 {
		t.Fatalf("expected multiple segments, got %d", len(files))
	}
	l.Close()
	l2, err := Open(dir, Options{MaxSegmentBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if recs := readAll(t, l2); len(recs) != 20 {
		t.Fatalf("got %d records after reopen, want 20", len(recs))
	}
}

func TestSyncPolicies(t *testing.T) {
	for _, p := range []SyncPolicy{SyncAlways, SyncInterval, SyncNever} {
		dir := t.TempDir()
		l := openTest(t, dir, Options{SyncPolicy: p, SyncInterval: 5})
		if _, err := l.Append(RecEntry, []byte("x")); err != nil {
			t.Fatalf("policy %v: %v", p, err)
		}
		if err := l.Sync(); err != nil {
			t.Fatalf("policy %v sync: %v", p, err)
		}
		l.Close()
		l2, err := Open(dir, Options{SyncPolicy: p, SyncInterval: 5})
		if err != nil {
			t.Fatalf("policy %v reopen: %v", p, err)
		}
		if recs := readAll(t, l2); len(recs) != 1 {
			t.Fatalf("policy %v: got %d records", p, len(recs))
		}
		l2.Close()
	}
}

func TestTruncateTailRemovesLaterSegments(t *testing.T) {
	dir := t.TempDir()
	l := openTest(t, dir, Options{MaxSegmentBytes: 96})
	var first Pos
	for i := 0; i < 30; i++ {
		p, err := l.Append(RecEntry, []byte(fmt.Sprintf("row-%02d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = p
		}
	}
	if err := l.TruncateTail(first); err != nil {
		t.Fatal(err)
	}
	if recs := readAll(t, l); len(recs) != 0 {
		t.Fatalf("got %d records, want 0", len(recs))
	}
	l.Close()
	l2, err := Open(dir, Options{MaxSegmentBytes: 96})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if recs := readAll(t, l2); len(recs) != 0 {
		t.Fatalf("got %d records after reopen, want 0", len(recs))
	}
}

func TestClosedLog(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	if _, err := l.Append(RecEntry, []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after close = %v, want ErrClosed", err)
	}
	if err := l.TruncateTail(Pos{Seg: 1, Off: 8}); !errors.Is(err, ErrClosed) {
		t.Fatalf("TruncateTail after close = %v", err)
	}
}

func TestParseSyncPolicy(t *testing.T) {
	cases := map[string]SyncPolicy{"always": SyncAlways, "interval": SyncInterval, "never": SyncNever, "ALWAYS": SyncAlways}
	for in, want := range cases {
		got, err := ParseSyncPolicy(in)
		if err != nil || got != want {
			t.Fatalf("ParseSyncPolicy(%q) = %v, %v", in, got, err)
		}
	}
	if _, err := ParseSyncPolicy("sometimes"); err == nil {
		t.Fatal("expected an error for an unknown policy")
	}
}
