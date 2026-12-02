// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package server serves the RESP2 client protocol on TCP. Writes go through
// the Raft log and return the reply the apply loop produced; reads on the
// leader wait for a read index and then read the local store; a follower
// either forwards the command to the leader or answers MOVED or ASK.
package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/raft"
	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/respclient"
	"github.com/swe-kristian/raftkv/internal/store"
)

// Options configures a Server.
type Options struct {
	// NodeID is this node's cluster ID, reported in INFO and MOVED.
	NodeID uint64
	// ListenAddr is the client listen address. Empty means 127.0.0.1:0.
	ListenAddr string
	// AdvertiseAddr is the address other nodes hand out in MOVED and ASK.
	// Empty means the bound address.
	AdvertiseAddr string
	// TLS secures the listener. Nil means plaintext.
	TLS *tls.Config
	// Raft is the consensus node.
	Raft Raft
	// Store is the replicated state machine.
	Store *store.Store
	// Cluster maps node IDs to client addresses, for forwarding and redirects.
	Cluster *Cluster
	// Redirect selects MOVED and ASK replies instead of forwarding.
	Redirect bool
	// MaxBulk and MaxArray bound client requests. Zero uses resp defaults.
	MaxBulk  int
	MaxArray int
	// IdleTimeout closes a client that sends nothing for this long. Zero
	// means five minutes.
	IdleTimeout time.Duration
	// ShutdownGrace bounds how long in-flight commands may finish after a
	// shutdown begins. Zero means five seconds.
	ShutdownGrace time.Duration
	// MaxClients caps concurrent connections. Zero means unlimited.
	MaxClients int
	// ForwardTLS is the client TLS config used when forwarding to a leader.
	ForwardTLS *tls.Config
	// ExtraInfo lets the owner add keys to the raft and transport INFO
	// sections.
	ExtraInfo func(section string, w *strings.Builder)
	// Logger receives connection and command errors. Nil discards them.
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.ListenAddr == "" {
		o.ListenAddr = "127.0.0.1:0"
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 5 * time.Minute
	}
	if o.ShutdownGrace <= 0 {
		o.ShutdownGrace = 5 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.Cluster == nil {
		o.Cluster = NewCluster(nil)
	}
	return o
}

// Server is a RESP2 listener.
type Server struct {
	opts    Options
	ln      net.Listener
	logger  *slog.Logger
	raft    Raft
	store   *store.Store
	cluster *Cluster
	results *Executor
	fwd     *forwarder

	reqSeq atomic.Uint64

	ctx     context.Context
	cancel  context.CancelFunc
	serveWg sync.WaitGroup
	connWg  sync.WaitGroup

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	// shuttingDown is set before connections are drained so new ones are refused.
	shuttingDown bool
	serveErr     error

	liveConns   atomic.Int64
	totalConns  atomic.Uint64
	processed   atomic.Uint64
	forwarded   atomic.Uint64
	redirects   atomic.Uint64
	pipelined   atomic.Uint64
	expiredKeys atomic.Uint64
}

// New binds the client listener. Call Serve to accept connections.
func New(opts Options) (*Server, error) {
	opts = opts.withDefaults()
	if opts.Store == nil {
		return nil, errors.New("server: Store is required")
	}
	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("server: listen %s: %w", opts.ListenAddr, err)
	}
	if opts.TLS != nil {
		ln = tls.NewListener(ln, opts.TLS)
	}
	if opts.AdvertiseAddr == "" {
		opts.AdvertiseAddr = ln.Addr().String()
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		opts:    opts,
		ln:      ln,
		logger:  opts.Logger,
		raft:    opts.Raft,
		store:   opts.Store,
		cluster: opts.Cluster,
		results: NewExecutor(opts.Store, 0, opts.Logger),
		fwd:     newForwarder(respclient.Options{TLS: opts.ForwardTLS}, 64),
		ctx:     ctx,
		cancel:  cancel,
		conns:   map[net.Conn]struct{}{},
	}
	return s, nil
}

// Addr returns the bound client address.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// AdvertiseAddr returns the address peers should hand out for this node.
func (s *Server) AdvertiseAddr() string { return s.opts.AdvertiseAddr }

// Executor returns the apply-loop executor so the owner can wire it to raft.
func (s *Server) Executor() *Executor { return s.results }

// SetRaft attaches the consensus node and the state machine. It must run
// before Serve; the split exists because raft needs the executor that the
// server owns, so one of the two has to be wired after construction.
func (s *Server) SetRaft(r Raft, st *store.Store) {
	s.mu.Lock()
	s.raft = r
	s.store = st
	s.mu.Unlock()
}

// SetRedirect switches between forwarding and redirect mode at runtime.
func (s *Server) SetRedirect(on bool) {
	s.mu.Lock()
	s.opts.Redirect = on
	s.mu.Unlock()
}

// Serve accepts connections until Shutdown or Close. It returns nil on a
// clean stop and the accept error otherwise.
func (s *Server) Serve() error {
	s.serveWg.Add(1)
	defer s.serveWg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			s.mu.Lock()
			draining := s.shuttingDown
			s.mu.Unlock()
			if draining || s.ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("server: accept: %w", err)
		}
		if n := s.liveConns.Load(); s.opts.MaxClients > 0 && n >= int64(s.opts.MaxClients) {
			c.Write(resp.Encode(resp.NewError("ERR max number of clients reached")))
			c.Close()
			continue
		}
		s.mu.Lock()
		if s.shuttingDown {
			s.mu.Unlock()
			c.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.totalConns.Add(1)
		s.connWg.Add(1)
		go s.serveConn(c)
	}
}

// serveConn runs one client connection. Commands run strictly in arrival
// order, which is what a client expects from a single connection; the
// reply buffer is flushed only when the input has no more buffered
// commands, so a pipeline costs one write per batch.
func (s *Server) serveConn(c net.Conn) {
	defer s.connWg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.Close()
	}()
	s.liveConns.Add(1)
	defer s.liveConns.Add(-1)
	if tc, ok := c.(*tls.Conn); ok {
		if err := tc.HandshakeContext(s.ctx); err != nil {
			s.logger.Debug("tls handshake failed", "err", err, "addr", c.RemoteAddr())
			return
		}
	}
	r := resp.NewReader(c, resp.Limits{MaxBulk: s.opts.MaxBulk, MaxArray: s.opts.MaxArray})
	w := bufio.NewWriterSize(c, 32<<10)
	for {
		if s.opts.IdleTimeout > 0 {
			c.SetReadDeadline(time.Now().Add(s.opts.IdleTimeout))
		}
		args, err := r.ReadCommand()
		if err != nil {
			if isConnEnd(err) {
				return
			}
			s.logger.Debug("protocol error", "err", err, "addr", c.RemoteAddr())
			resp.WriteValue(w, resp.NewError("ERR Protocol error: "+err.Error()))
			w.Flush()
			return
		}
		if len(args) == 0 {
			continue
		}
		args[0] = strings.ToUpper(args[0])
		close := false
		v := resp.OK()
		if s.ctx.Err() != nil {
			v = resp.NewError(errShuttingDown.Error())
		} else {
			v, close = s.execute(s.ctx, args)
		}
		s.processed.Add(1)
		if r.Buffered() > 0 {
			s.pipelined.Add(1)
		}
		if err := resp.WriteValue(w, v); err != nil {
			return
		}
		if close || r.Buffered() == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if close {
			return
		}
	}
}

// execute dispatches one validated command. The second result asks the
// connection to close after the reply is written.
func (s *Server) execute(ctx context.Context, args []string) (resp.Value, bool) {
	cmd, ok := Commands[args[0]]
	if !ok {
		return unknownCommand(args), false
	}
	if !cmd.ArityOK(len(args)) {
		return resp.NewError(arityError(cmd.Name).Error()), false
	}
	switch cmd.Name {
	case "QUIT":
		return resp.OK(), true
	case "PING":
		if len(args) == 1 {
			return resp.NewSimple("PONG"), false
		}
		return resp.NewBulkString(args[1]), false
	case "ECHO":
		return resp.NewBulkString(args[1]), false
	case "INFO":
		return s.cmdInfo(args), false
	case "COMMAND":
		return s.cmdCommand(args), false
	case "ASKING":
		return resp.OK(), false
	}
	if cmd.validate != nil {
		if err := cmd.validate(args); err != nil {
			return resp.NewError(err.Error()), false
		}
	}
	if cmd.ReadOnly {
		return s.read(ctx, cmd, args), false
	}
	if !s.raft.IsLeader() {
		return s.notLeader(ctx, args), false
	}
	v, notLeader := s.propose(ctx, args)
	if notLeader {
		// The leadership changed between the check and the proposal.
		return s.notLeader(ctx, args), false
	}
	return v, false
}

// read serves a read on the leader: a read index fixed at the call, the
// state machine applied to it, then a local read. The reply reflects every
// write that committed before the call, which is linearizability.
func (s *Server) read(ctx context.Context, cmd *Command, args []string) resp.Value {
	if !s.raft.IsLeader() {
		return s.notLeader(ctx, args)
	}
	idx, err := s.raft.ReadIndex(ctx)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return s.notLeader(ctx, args)
		}
		return s.proposeError(err)
	}
	if err := s.raft.WaitApplied(ctx, idx); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return s.notLeader(ctx, args)
		}
		return s.proposeError(err)
	}
	return cmd.read(s.store, args)
}

func isConnEnd(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		isTimeout(err)
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Shutdown stops accepting, lets in-flight commands finish for up to the
// grace period, then closes remaining connections.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shuttingDown = true
	s.mu.Unlock()
	err := s.ln.Close()
	s.cancel()
	done := make(chan struct{})
	go func() {
		s.serveWg.Wait()
		s.connWg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	case <-time.After(s.opts.ShutdownGrace):
	}
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.fwd.close()
	return err
}

// Close shuts down immediately.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), s.opts.ShutdownGrace)
	defer cancel()
	return s.Shutdown(ctx)
}
