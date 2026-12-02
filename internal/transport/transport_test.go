// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/swe-kristian/raftkv/internal/raftpb"
)

type inbox struct {
	mu   sync.Mutex
	msgs []raftpb.Message
	ch   chan raftpb.Message
}

func newInbox() *inbox { return &inbox{ch: make(chan raftpb.Message, 256)} }

func (b *inbox) handle(m raftpb.Message) {
	b.mu.Lock()
	b.msgs = append(b.msgs, m)
	b.mu.Unlock()
	b.ch <- m
}

func (b *inbox) wait(t *testing.T, want func(raftpb.Message) bool) raftpb.Message {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-b.ch:
			if want(m) {
				return m
			}
		case <-deadline:
			t.Fatal("message did not arrive")
		}
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func startPair(t *testing.T, serverTLS, clientTLS *tls.Config) (*Transport, *Transport, *inbox, *inbox) {
	t.Helper()
	a1, a2 := freeAddr(t), freeAddr(t)
	ta, err := New(Options{ID: 1, ListenAddr: a1, Peers: map[uint64]string{1: a1, 2: a2}, ServerTLS: serverTLS, ClientTLS: clientTLS, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := New(Options{ID: 2, ListenAddr: a2, Peers: map[uint64]string{1: a1, 2: a2}, ServerTLS: serverTLS, ClientTLS: clientTLS, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ba, bb := newInbox(), newInbox()
	ta.SetHandler(ba.handle)
	tb.SetHandler(bb.handle)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		ta.Close()
		tb.Close()
	})
	go ta.Serve(ctx)
	go tb.Serve(ctx)
	return ta, tb, ba, bb
}

func TestDeliverBothDirections(t *testing.T) {
	ta, tb, ba, bb := startPair(t, nil, nil)
	ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 7, Commit: 3})
	tb.Send(raftpb.Message{Type: raftpb.MsgAppendResp, From: 2, To: 1, Term: 7, Index: 3})
	if m := bb.wait(t, func(m raftpb.Message) bool { return m.Type == raftpb.MsgAppend }); m.Commit != 3 || m.Term != 7 {
		t.Fatalf("append arrived altered: %+v", m)
	}
	if m := ba.wait(t, func(m raftpb.Message) bool { return m.Type == raftpb.MsgAppendResp }); m.Index != 3 {
		t.Fatalf("resp arrived altered: %+v", m)
	}
	sent, recv, acc, _ := ta.Stats()
	if sent == 0 || recv == 0 || acc != 1 {
		t.Fatalf("stats sent=%d recv=%d accepted=%d", sent, recv, acc)
	}
}

func TestReconnectAfterPeerRestart(t *testing.T) {
	ta, tb, ba, bb := startPair(t, nil, nil)
	ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 1})
	bb.wait(t, func(m raftpb.Message) bool { return m.Type == raftpb.MsgAppend })
	// Restart node 2 on a new address and tell node 1 about it.
	a2 := freeAddr(t)
	if err := tb.Close(); err != nil {
		t.Fatal(err)
	}
	tb2, err := New(Options{ID: 2, ListenAddr: a2, Peers: map[uint64]string{1: ta.AdvertiseAddr(), 2: a2}})
	if err != nil {
		t.Fatal(err)
	}
	bb2 := newInbox()
	tb2.SetHandler(bb2.handle)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		tb2.Close()
	})
	go tb2.Serve(ctx)
	ta.SetPeer(2, a2)
	// The old inbox is irrelevant; node 2 learns node 1's address through
	// the message, but it dials the configured one, which still works.
	ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 2})
	if m := bb2.wait(t, func(m raftpb.Message) bool { return m.Term == 2 }); m.Type != raftpb.MsgAppend {
		t.Fatalf("unexpected message %+v", m)
	}
	tb2.Send(raftpb.Message{Type: raftpb.MsgAppendResp, From: 2, To: 1, Term: 2, Index: 9})
	ba.wait(t, func(m raftpb.Message) bool { return m.Index == 9 })
}

func TestRemovePeerStopsDelivery(t *testing.T) {
	ta, _, _, bb := startPair(t, nil, nil)
	ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 1})
	bb.wait(t, func(m raftpb.Message) bool { return m.Type == raftpb.MsgAppend })
	ta.RemovePeer(2)
	ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 2})
	time.Sleep(150 * time.Millisecond)
	bb.mu.Lock()
	n := len(bb.msgs)
	bb.mu.Unlock()
	if n != 1 {
		t.Fatalf("node 2 received %d messages after removal, want 1", n)
	}
}

func TestQueueOverflowDropsOldestWithoutBlocking(t *testing.T) {
	addr := freeAddr(t)
	tr, err := New(Options{ID: 1, ListenAddr: freeAddr(t), Peers: map[uint64]string{1: "x", 2: addr}, QueueSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	// Nothing listens on addr, so the queue fills.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			tr.Send(raftpb.Message{Type: raftpb.MsgAppend, To: 2, Term: uint64(i)})
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Send blocked on a full queue")
	}
	_, _, _, dropped := tr.Stats()
	if dropped == 0 {
		t.Fatal("expected drops on a full queue")
	}
}

func TestBadFrameClosesConnection(t *testing.T) {
	ta, _, _, _ := startPair(t, nil, nil)
	c, err := net.Dial("tcp", ta.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], maxFrame+1)
	if _, err := c.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("server kept the connection open after an oversized frame")
	}
}

func TestSelfSignedTLS(t *testing.T) {
	cert, key := selfSigned(t, "127.0.0.1")
	serverTLS := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	pool := x509.NewCertPool()
	pool.AddCert(key)
	clientTLS := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	ta, _, _, bb := startPair(t, serverTLS, clientTLS)
	ta.Send(raftpb.Message{Type: raftpb.MsgRequestVote, From: 1, To: 2, Term: 3, PreVote: true})
	m := bb.wait(t, func(m raftpb.Message) bool { return m.Type == raftpb.MsgRequestVote })
	if !m.PreVote || m.Term != 3 {
		t.Fatalf("message altered over TLS: %+v", m)
	}
}

func TestPlaintextDialToTLSListenerFails(t *testing.T) {
	cert, _ := selfSigned(t, "127.0.0.1")
	serverTLS := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	ta, _, _, _ := startPair(t, serverTLS, nil)
	// Node 2 speaks plaintext to a TLS listener; the handshake fails and the
	// dialer retries instead of crashing.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		ta.Send(raftpb.Message{Type: raftpb.MsgAppend, From: 1, To: 2, Term: 1})
		time.Sleep(20 * time.Millisecond)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	tr, err := New(Options{ID: 1, Peers: map[uint64]string{1: "x", 2: freeAddr(t)}})
	if err != nil {
		t.Fatal(err)
	}
	go tr.Serve(context.Background())
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func selfSigned(t *testing.T, host string) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostIP := net.ParseIP(host)
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	// Go verifies an IP literal against IP SANs only; a DNS SAN holding an
	// address string would never match.
	if hostIP != nil {
		tmpl.IPAddresses = []net.IP{hostIP}
	} else {
		tmpl.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, leaf
}
