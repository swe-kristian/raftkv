// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"testing"
	"time"
)

func TestSetGetDelete(t *testing.T) {
	s := New()
	if _, ok := s.Get([]byte("a")); ok {
		t.Fatal("empty store returned a value")
	}
	s.Set([]byte("a"), []byte("1"), 0)
	if v, ok := s.Get([]byte("a")); !ok || string(v) != "1" {
		t.Fatalf("Get = %q, %v", v, ok)
	}
	s.Set([]byte("a"), []byte("2"), 0)
	if v, _ := s.Get([]byte("a")); string(v) != "2" {
		t.Fatalf("Get after overwrite = %q", v)
	}
	if !s.Delete([]byte("a")) {
		t.Fatal("Delete reported false for a live key")
	}
	if _, ok := s.Get([]byte("a")); ok {
		t.Fatal("deleted key still present")
	}
	if s.Delete([]byte("a")) {
		t.Fatal("Delete reported true for a missing key")
	}
	if s.DBSize() != 0 {
		t.Fatalf("DBSize = %d, want 0", s.DBSize())
	}
}

// TestAgainstMap runs random operations against a Go map as the reference
// model. It exercises tree splits, merges, and borrows at every height.
func TestAgainstMap(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	s := New()
	ref := map[string]string{}
	for i := 0; i < 20000; i++ {
		k := "k" + strconv.Itoa(rng.Intn(3000))
		switch rng.Intn(4) {
		case 0, 1:
			v := "v" + strconv.Itoa(rng.Intn(1<<20))
			s.Set([]byte(k), []byte(v), 0)
			ref[k] = v
		case 2:
			live := ref[k] != ""
			if got := s.Delete([]byte(k)); got != live {
				t.Fatalf("Delete(%q) = %v, want %v", k, got, live)
			}
			delete(ref, k)
		case 3:
			want, in := ref[k]
			got, ok := s.Get([]byte(k))
			if ok != in || string(got) != want {
				t.Fatalf("Get(%q) = %q, %v; want %q, %v", k, got, ok, want, in)
			}
		}
	}
	if s.DBSize() != len(ref) {
		t.Fatalf("DBSize = %d, want %d", s.DBSize(), len(ref))
	}
	for k, v := range ref {
		got, ok := s.Get([]byte(k))
		if !ok || string(got) != v {
			t.Fatalf("final Get(%q) = %q, %v; want %q", k, got, ok, v)
		}
	}
}

func TestKeysSorted(t *testing.T) {
	s := New()
	rng := rand.New(rand.NewSource(3))
	seen := map[string]bool{}
	var want []string
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("user:%04d", rng.Intn(100000))
		s.Set([]byte(k), []byte("x"), 0)
		if !seen[k] {
			seen[k] = true
			want = append(want, k)
		}
	}
	sort.Strings(want)
	got := s.Keys("*", 0)
	if len(got) != len(want) {
		t.Fatalf("got %d keys, want %d", len(got), len(want))
	}
	for i := range got {
		if string(got[i]) != want[i] {
			t.Fatalf("key %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestTTL(t *testing.T) {
	s := New()
	s.Set([]byte("k"), []byte("v"), 50*time.Millisecond)
	if v, ok := s.Get([]byte("k")); !ok || string(v) != "v" {
		t.Fatal("key missing before expiry")
	}
	if _, ok := s.TTL([]byte("k")); !ok {
		t.Fatal("TTL reported no expiry")
	}
	time.Sleep(60 * time.Millisecond)
	if _, ok := s.Get([]byte("k")); ok {
		t.Fatal("key still visible after expiry")
	}
	if _, ok := s.TTL([]byte("k")); ok {
		t.Fatal("TTL reported an expiry for a dead key")
	}
}

func TestExpirePersist(t *testing.T) {
	s := New()
	s.Set([]byte("k"), []byte("v"), 0)
	if _, ok := s.TTL([]byte("k")); ok {
		t.Fatal("key without TTL reported a TTL")
	}
	if !s.Expire([]byte("k"), time.Hour) {
		t.Fatal("Expire failed on a live key")
	}
	if _, ok := s.TTL([]byte("k")); !ok {
		t.Fatal("Expire did not set a TTL")
	}
	if !s.Persist([]byte("k")) {
		t.Fatal("Persist failed on a live key")
	}
	if _, ok := s.TTL([]byte("k")); ok {
		t.Fatal("Persist did not clear the TTL")
	}
	if s.Expire([]byte("missing"), time.Hour) {
		t.Fatal("Expire succeeded on a missing key")
	}
	if s.Persist([]byte("missing")) {
		t.Fatal("Persist succeeded on a missing key")
	}
}

func TestKeysPattern(t *testing.T) {
	cases := []struct {
		pattern string
		key     string
		want    bool
	}{
		{"*", "anything", true},
		{"user:*", "user:42", true},
		{"user:*", "group:42", false},
		{"h?llo", "hello", true},
		{"h?llo", "hallo", true},
		{"h?llo", "heello", false},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hollo", false},
		{"h[^ae]llo", "hollo", true},
		{"h[^ae]llo", "hallo", false},
		{"h[a-c]llo", "hbllo", true},
		{"h[a-c]llo", "hdllo", false},
		{"a\\*b", "a*b", true},
		{"a\\*b", "axb", false},
		{"*", "", true},
	}
	for _, c := range cases {
		if got := Match([]byte(c.pattern), []byte(c.key)); got != c.want {
			t.Errorf("Match(%q, %q) = %v, want %v", c.pattern, c.key, got, c.want)
		}
	}
}

func TestSnapshotRestore(t *testing.T) {
	s := New()
	for i := 0; i < 1000; i++ {
		s.Set([]byte(fmt.Sprintf("key-%04d", i)), []byte(fmt.Sprintf("value-%04d", i)), 0)
	}
	s.Set([]byte("dies"), []byte("soon"), 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	var buf bytes.Buffer
	if err := s.Snapshot(&buf); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	r := New()
	if err := r.Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if r.DBSize() != 1000 {
		t.Fatalf("restored DBSize = %d, want 1000", r.DBSize())
	}
	if _, ok := r.Get([]byte("dies")); ok {
		t.Fatal("expired key came back from the snapshot")
	}
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%04d", i)
		v, ok := r.Get([]byte(k))
		if !ok || string(v) != fmt.Sprintf("value-%04d", i) {
			t.Fatalf("restored Get(%q) = %q, %v", k, v, ok)
		}
	}
	bad := buf.Bytes()
	bad[len(bad)-1] ^= 0xff
	if err := New().Restore(bytes.NewReader(bad)); err == nil {
		t.Fatal("Restore accepted a corrupted snapshot")
	}
	if err := New().Restore(bytes.NewReader([]byte("garbage"))); err == nil {
		t.Fatal("Restore accepted garbage")
	}
}

func TestSweepExpired(t *testing.T) {
	s := New()
	for i := 0; i < 200; i++ {
		s.Set([]byte(fmt.Sprintf("k%03d", i)), []byte("v"), 5*time.Millisecond)
	}
	s.Set([]byte("survivor"), []byte("v"), 0)
	time.Sleep(10 * time.Millisecond)
	removed := 0
	for i := 0; i < 20; i++ {
		removed += s.SweepExpired(50)
	}
	if removed != 200 {
		t.Fatalf("swept %d keys, want 200", removed)
	}
	if s.DBSize() != 1 {
		t.Fatalf("DBSize after sweep = %d, want 1", s.DBSize())
	}
	if _, ok := s.Get([]byte("survivor")); !ok {
		t.Fatal("sweep removed a live key")
	}
}

func TestExistsAndType(t *testing.T) {
	s := New()
	s.Set([]byte("a"), []byte("1"), 0)
	s.Set([]byte("b"), []byte("2"), 5*time.Millisecond)
	if n := s.Exists([]byte("a"), []byte("b"), []byte("c")); n != 2 {
		t.Fatalf("Exists = %d, want 2", n)
	}
	time.Sleep(10 * time.Millisecond)
	if n := s.Exists([]byte("a"), []byte("b")); n != 1 {
		t.Fatalf("Exists after expiry = %d, want 1", n)
	}
	if s.Type([]byte("a")) != "string" || s.Type([]byte("zz")) != "none" {
		t.Fatal("Type returned the wrong type")
	}
}

func TestFlush(t *testing.T) {
	s := New()
	s.Set([]byte("a"), []byte("1"), 0)
	s.Flush()
	if s.DBSize() != 0 {
		t.Fatalf("DBSize after Flush = %d", s.DBSize())
	}
	if _, ok := s.Get([]byte("a")); ok {
		t.Fatal("key survived Flush")
	}
}

func TestUpdate(t *testing.T) {
	s := New()
	inc := func(delta int64) func(Value, bool) (Value, error) {
		return func(v Value, ok bool) (Value, error) {
			n := int64(0)
			if ok {
				var err error
				n, err = strconv.ParseInt(string(v.Data), 10, 64)
				if err != nil {
					return Value{}, err
				}
			}
			v.Data = []byte(strconv.FormatInt(n+delta, 10))
			return v, nil
		}
	}
	if err := s.Update([]byte("c"), inc(5)); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("c"), []byte("0"), time.Hour)
	if err := s.Update([]byte("c"), inc(3)); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get([]byte("c")); string(v) != "3" {
		t.Fatalf("INCR on a missing key gave %q, want 3", v)
	}
	ttl, ok := s.TTL([]byte("c"))
	if !ok || ttl <= 0 || ttl > time.Hour {
		t.Fatalf("Update dropped the TTL: %v %v", ttl, ok)
	}
	s.Set([]byte("bad"), []byte("x"), 0)
	if err := s.Update([]byte("bad"), inc(1)); err == nil {
		t.Fatal("expected a parse error on a non-numeric value")
	}
	if v, _ := s.Get([]byte("bad")); string(v) != "x" {
		t.Fatalf("a failed Update changed the value to %q", v)
	}
	s.Set([]byte("gone"), []byte("1"), time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	if err := s.Update([]byte("gone"), inc(2)); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get([]byte("gone")); string(v) != "2" {
		t.Fatalf("an expired key did not read as zero: %q", v)
	}
}
