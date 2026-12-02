// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package transport moves Raft messages between nodes over TCP. Each peer
// gets a persistent outgoing connection with reconnect and a bounded queue;
// incoming connections are accepted on one listener and dispatched by the
// message's From field. Frames are a big-endian uint32 length followed by a
// raftpb message, which lets a test proxy parse, delay, drop, or duplicate
// whole protocol messages.
package transport

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/raftpb"
)

// Errors returned by the transport.
var (
	ErrClosed    = errors.New("transport: closed")
	ErrFrameSize = errors.New("transport: frame exceeds limit")
)

// Options configures a Transport.
type Options struct {
	// ID is the local node, used for logging and for the bind address.
	ID uint64
	// ListenAddr is the peer listen address. Empty means 127.0.0.1:0.
	ListenAddr string
	// AdvertiseAddr is what peers dial. Empty means the bound ListenAddr.
	AdvertiseAddr string
	// Peers maps node IDs to addresses, including this node.
	Peers map[uint64]string
	// ServerTLS secures the listener. Nil means plaintext.
	ServerTLS *tls.Config
	// ClientTLS secures outgoing dials. Nil means plaintext.
	ClientTLS *tls.Config
	// QueueSize bounds per-peer outgoing queues. Zero means 1024.
	QueueSize int
	// DialTimeout bounds one dial attempt. Zero means 2s.
	DialTimeout time.Duration
	// Logger receives connection events. Nil discards them.
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.ListenAddr == "" {
		o.ListenAddr = "127.0.0.1:0"
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 1024
	}
	if o.DialTimeout <= 0 {
		o.DialTimeout = 2 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return o
}

// Handler receives every decoded message from any peer.
type Handler func(raftpb.Message)

type peer struct {
	addr    string
	out     chan raftpb.Message
	dropped atomic.Uint64
	conn    atomic.Pointer[net.Conn]
	// retry holds the message whose write failed on a closing connection so
	// it is the first thing the reconnected sender transmits.
	retry chan raftpb.Message
}

type Transport struct {
	opts    Options
	ln      net.Listener
	handler Handler

	mu    sync.Mutex
	peers map[uint64]*peer
	// dialing records which peers already have a dialLoop, so Serve and
	// SetPeer never start two writers for one queue.
	dialing  map[uint64]bool
	closed   bool
	accepted map[net.Conn]struct{}

	dialedConns map[net.Conn]struct{}
	connsMu     sync.Mutex

	stop chan struct{}
	// ctx is cancelled by Close so a dial in flight aborts instead of holding
	// Close for the full dial timeout.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	acceptedTotal atomic.Uint64
	received      atomic.Uint64
	sent          atomic.Uint64
}

// New listens on ListenAddr and prepares peer queues. Call SetHandler
// before Serve or pass the handler to Serve; dialing starts with Serve.
func New(opts Options) (*Transport, error) {
	opts = opts.withDefaults()
	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen %s: %w", opts.ListenAddr, err)
	}
	if opts.ServerTLS != nil {
		ln = tls.NewListener(ln, opts.ServerTLS)
	}
	if opts.AdvertiseAddr == "" {
		opts.AdvertiseAddr = ln.Addr().String()
	}
	t := &Transport{
		opts:        opts,
		ln:          ln,
		peers:       map[uint64]*peer{},
		dialing:     map[uint64]bool{},
		accepted:    map[net.Conn]struct{}{},
		dialedConns: map[net.Conn]struct{}{},
		stop:        make(chan struct{}),
	}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	for id, addr := range opts.Peers {
		if id == opts.ID {
			continue
		}
		t.peers[id] = newPeer(addr, opts.QueueSize)
	}
	return t, nil
}

// AdvertiseAddr returns the address peers should dial.
func (t *Transport) AdvertiseAddr() string { return t.opts.AdvertiseAddr }

// Addr returns the bound peer listen address.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// SetHandler installs the message receiver.
func (t *Transport) SetHandler(h Handler) { t.handler = h }

// Serve accepts connections and runs one dialer per peer. It blocks until
// Close or ctx is done.
func (t *Transport) Serve(ctx context.Context) error {
	t.mu.Lock()
	ids := make([]uint64, 0, len(t.peers))
	for id := range t.peers {
		ids = append(ids, id)
	}
	t.mu.Unlock()
	for _, id := range ids {
		t.startDialer(id)
	}
	go func() {
		select {
		case <-ctx.Done():
			t.Close()
		case <-t.stop:
		}
	}()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.stop:
				return nil
			default:
			}
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("transport: accept: %w", err)
		}
		t.acceptedTotal.Add(1)
		t.connsMu.Lock()
		if t.isClosed() {
			t.connsMu.Unlock()
			c.Close()
			return nil
		}
		// Register under connsMu so Close either sees the connection in the
		// map with its WaitGroup count already added, or closes the listener
		// before this accept is handled. Adding after a concurrent wg.Wait
		// would let Close return with a reader still running.
		t.accepted[c] = struct{}{}
		t.wg.Add(1)
		t.connsMu.Unlock()
		go t.readLoop(c)
	}
}

func (t *Transport) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// Send queues a message for its destination. It never blocks the Raft run
// loop; when a peer's queue is full the oldest message is dropped so a
// newer heartbeat or append still gets through.
func (t *Transport) Send(m raftpb.Message) {
	t.mu.Lock()
	p := t.peers[m.To]
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return
	}
	if p == nil {
		return
	}
	select {
	case p.out <- m:
		t.sent.Add(1)
	default:
		select {
		case <-p.out:
			p.dropped.Add(1)
		default:
		}
		select {
		case p.out <- m:
			t.sent.Add(1)
		default:
		}
	}
}

// startDialer launches the peer's dial loop unless one is already running.
func (t *Transport) startDialer(id uint64) {
	t.mu.Lock()
	if t.closed || t.dialing[id] || t.peers[id] == nil {
		t.mu.Unlock()
		return
	}
	t.dialing[id] = true
	t.wg.Add(1)
	t.mu.Unlock()
	go t.dialLoop(id)
}

// SetPeer registers or replaces a peer address, for membership changes.
func (t *Transport) SetPeer(id uint64, addr string) {
	t.mu.Lock()
	p, existed := t.peers[id]
	if existed {
		p.addr = addr
	} else {
		p = newPeer(addr, t.opts.QueueSize)
		t.peers[id] = p
	}
	t.mu.Unlock()
	if !existed {
		t.startDialer(id)
	}
	// An existing connection keeps the old address until it fails, so close it
	// now; dialLoop reconnects to the new address.
	if c := p.conn.Load(); c != nil {
		(*c).Close()
	}
}

// RemovePeer drops a peer and its queue. The dial goroutine exits once it
// sees the peer gone.
func (t *Transport) RemovePeer(id uint64) {
	t.mu.Lock()
	p := t.peers[id]
	delete(t.peers, id)
	t.mu.Unlock()
	if p == nil {
		return
	}
	if c := p.conn.Load(); c != nil {
		(*c).Close()
	}
}

// Stats reports counters for INFO.
func (t *Transport) Stats() (sent, received, accepted, dropped uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.peers {
		dropped += p.dropped.Load()
	}
	return t.sent.Load(), t.received.Load(), t.acceptedTotal.Load(), dropped
}

func newPeer(addr string, queue int) *peer {
	return &peer{addr: addr, out: make(chan raftpb.Message, queue), retry: make(chan raftpb.Message, 1)}
}

// takeRetry pops the requeued message, if any.
func (p *peer) takeRetry() (raftpb.Message, bool) {
	select {
	case m := <-p.retry:
		return m, true
	default:
		return raftpb.Message{}, false
	}
}

// putRetry requeues m; a slot already holding a message is replaced, since
// the newer message supersedes the older one in every Raft message type.
func (p *peer) putRetry(m raftpb.Message) {
	select {
	case p.retry <- m:
	default:
		select {
		case <-p.retry:
		default:
		}
		p.retry <- m
	}
}

// Close stops the listener, every connection, and every goroutine.
func (t *Transport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	close(t.stop)
	t.cancel()
	t.mu.Unlock()
	err := t.ln.Close()
	t.connsMu.Lock()
	for c := range t.accepted {
		c.Close()
		delete(t.accepted, c)
	}
	for c := range t.dialedConns {
		c.Close()
		delete(t.dialedConns, c)
	}
	t.connsMu.Unlock()
	t.wg.Wait()
	return err
}

func (t *Transport) dialLoop(id uint64) {
	defer t.wg.Done()
	defer func() {
		t.mu.Lock()
		delete(t.dialing, id)
		t.mu.Unlock()
	}()
	backoff := 100 * time.Millisecond
	for {
		t.mu.Lock()
		p, closed := t.peers[id], t.closed
		t.mu.Unlock()
		if closed || p == nil {
			return
		}
		c, err := t.dial(t.ctx, p.addr)
		if err != nil {
			select {
			case <-time.After(backoff):
			case <-t.stop:
				return
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 100 * time.Millisecond
		t.runConn(p, c)
		select {
		case <-t.stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (t *Transport) dial(ctx context.Context, addr string) (net.Conn, error) {
	d := net.Dialer{Timeout: t.opts.DialTimeout}
	if t.opts.ClientTLS != nil {
		cfg := t.opts.ClientTLS.Clone()
		host, _, err := net.SplitHostPort(addr)
		if err == nil && cfg.ServerName == "" {
			cfg.ServerName = host
		}
		dialer := &tls.Dialer{NetDialer: &d, Config: cfg}
		return dialer.DialContext(ctx, "tcp", addr)
	}
	return d.DialContext(ctx, "tcp", addr)
}

// runConn owns one outgoing connection: it writes queued frames until the
// connection fails, then returns so dialLoop can reconnect.
func (t *Transport) runConn(p *peer, c net.Conn) {
	p.conn.Store(&c)
	t.connsMu.Lock()
	if t.isClosed() {
		t.connsMu.Unlock()
		c.Close()
		return
	}
	t.dialedConns[c] = struct{}{}
	t.connsMu.Unlock()
	defer func() {
		c.Close()
		t.connsMu.Lock()
		delete(t.dialedConns, c)
		t.connsMu.Unlock()
	}()
	// Drain anything the remote side sends on this connection so its
	// writes never stall; every peer also dials us, so inbound frames
	// arrive on the accepted connection.
	go io.Copy(io.Discard, c)
	for {
		if m, ok := p.takeRetry(); ok {
			if err := writeFrame(c, m); err != nil {
				p.putRetry(m)
				return
			}
			continue
		}
		select {
		case <-t.stop:
			return
		case <-t.ctx.Done():
			return
		case m := <-p.out:
			if err := writeFrame(c, m); err != nil {
				p.putRetry(m)
				return
			}
		}
	}
}

func (t *Transport) readLoop(c net.Conn) {
	defer t.wg.Done()
	// The connection stays in the accepted set until this loop exits; Close
	// relies on that set to unblock a reader parked in recv.
	defer func() {
		c.Close()
		t.connsMu.Lock()
		delete(t.accepted, c)
		t.connsMu.Unlock()
	}()
	for {
		m, err := readFrame(c)
		if err != nil {
			return
		}
		t.received.Add(1)
		if t.handler != nil {
			t.handler(m)
		}
	}
}

const maxFrame = raftpb.MaxMessageSize

func writeFrame(w io.Writer, m raftpb.Message) error {
	b := raftpb.EncodeMessage(m)
	if len(b) > maxFrame {
		return ErrFrameSize
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func readFrame(r io.Reader) (raftpb.Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return raftpb.Message{}, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxFrame {
		return raftpb.Message{}, ErrFrameSize
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return raftpb.Message{}, err
	}
	return raftpb.DecodeMessage(b)
}
