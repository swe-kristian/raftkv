// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package respclient is a small RESP2 client used by the benchmark, the chaos
// harness, the server's leader forwarder, and integration tests. A Client
// owns one connection; it reconnects on the next call after the peer closes
// an idle connection, and every call honours its context deadline and
// cancellation.
package respclient

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
)

// Options configures a Client.
type Options struct {
	// DialTimeout bounds connection establishment. Zero means 2s.
	DialTimeout time.Duration
	// TLS enables TLS for the dial. Nil means plaintext.
	TLS *tls.Config
	// MaxBulk caps an accepted reply element. Zero means the resp default.
	MaxBulk int
	// MaxArray caps an accepted reply array length. Zero means the resp default.
	MaxArray int
}

func (o Options) withDefaults() Options {
	if o.DialTimeout <= 0 {
		o.DialTimeout = 2 * time.Second
	}
	return o
}

// Client is a synchronous connection to one server.
type Client struct {
	addr string
	opts Options

	mu   sync.Mutex
	conn net.Conn
	r    *resp.Reader
	w    *bufio.Writer
}

// Dial connects to addr. The connection is established eagerly so a wrong
// address fails here instead of on the first command.
func Dial(ctx context.Context, addr string, opts Options) (*Client, error) {
	opts = opts.withDefaults()
	c := &Client{addr: addr, opts: opts}
	if err := c.connect(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) connect(ctx context.Context) error {
	d := net.Dialer{Timeout: c.opts.DialTimeout}
	var (
		conn net.Conn
		err  error
	)
	if c.opts.TLS != nil {
		cfg := c.opts.TLS.Clone()
		if cfg.ServerName == "" {
			host, _, serr := net.SplitHostPort(c.addr)
			if serr == nil {
				cfg.ServerName = host
			}
		}
		conn, err = (&tls.Dialer{NetDialer: &d, Config: cfg}).DialContext(ctx, "tcp", c.addr)
	} else {
		conn, err = d.DialContext(ctx, "tcp", c.addr)
	}
	if err != nil {
		return fmt.Errorf("respclient: dial %s: %w", c.addr, err)
	}
	c.conn = conn
	c.r = resp.NewReader(conn, resp.Limits{MaxBulk: c.opts.MaxBulk, MaxArray: c.opts.MaxArray})
	c.w = bufio.NewWriterSize(conn, 16<<10)
	return nil
}

// Addr returns the server address.
func (c *Client) Addr() string { return c.addr }

// Do sends one command and returns its reply. A reply of kind resp.Error is
// returned as a value, not a Go error; use Err to convert it.
func (c *Client) Do(ctx context.Context, args ...string) (resp.Value, error) {
	vals, err := c.DoBatch(ctx, [][]string{args})
	if err != nil {
		return resp.Value{}, err
	}
	return vals[0], nil
}

// DoBatch pipelines cmds on one connection and returns one reply per command
// in order. It is the throughput path: N commands cost one write and one
// read syscall per reply instead of N round trips.
func (c *Client) DoBatch(ctx context.Context, cmds [][]string) ([]resp.Value, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		if err := c.connect(ctx); err != nil {
			return nil, err
		}
	}
	vals, err := c.roundTrip(ctx, cmds)
	if err != nil && stale(err) {
		// The server closed an idle connection or the peer reset it before
		// the first reply byte, so nothing was processed; retry once on a
		// fresh connection rather than pushing the failure to the caller.
		c.drop()
		if cerr := c.connect(ctx); cerr != nil {
			return nil, cerr
		}
		vals, err = c.roundTrip(ctx, cmds)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if c.conn != nil {
			c.drop()
		}
		return nil, err
	}
	return vals, nil
}

func (c *Client) roundTrip(ctx context.Context, cmds [][]string) ([]resp.Value, error) {
	stop := context.AfterFunc(ctx, func() {
		if c.conn != nil {
			c.conn.SetDeadline(time.Now())
		}
	})
	defer stop()
	for _, cmd := range cmds {
		if _, err := c.w.Write(resp.EncodeCommand(cmd)); err != nil {
			return nil, err
		}
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	vals := make([]resp.Value, len(cmds))
	for i := range cmds {
		v, err := c.r.ReadValue()
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

func (c *Client) drop() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// Close releases the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.w.Flush()
	c.drop()
	return err
}

// stale reports whether err means the connection died before any reply
// byte of this batch was read, which makes a retry safe.
func stale(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var se *net.OpError
	if errors.As(err, &se) && se.Err != nil {
		return errors.Is(se.Err, syscall.ECONNRESET) || errors.Is(se.Err, syscall.EPIPE)
	}
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, net.ErrClosed)
}

// Err converts an error reply into a Go error and returns nil for every
// other reply kind. The error text keeps its code, so callers can match
// MOVED, ASK, CLUSTERDOWN, and TRYAGAIN prefixes.
func Err(v resp.Value) error {
	if v.Kind != resp.Error {
		return nil
	}
	return &ReplyError{Text: v.Str}
}

// ReplyError is a server-side error reply.
type ReplyError struct {
	Text string
}

func (e *ReplyError) Error() string { return e.Text }

// Code returns the first word of the reply, for example MOVED or ERR.
func (e *ReplyError) Code() string {
	if i := strings.IndexByte(e.Text, ' '); i >= 0 {
		return e.Text[:i]
	}
	return e.Text
}

// Redirect parses a MOVED or ASK reply into the node ID and address it
// points at. Raftkv puts the leader's node ID where Redis Cluster puts a
// slot number, because raftkv does not shard keys.
func Redirect(e *ReplyError) (id uint64, addr string, ok bool) {
	parts := strings.Fields(e.Text)
	if len(parts) != 3 || (parts[0] != "MOVED" && parts[0] != "ASK") {
		return 0, "", false
	}
	var n uint64
	if _, err := fmt.Sscanf(parts[1], "%d", &n); err != nil {
		return 0, "", false
	}
	return n, parts[2], true
}

// ParseInfo turns an INFO reply into a flat map. Section headers such as
// "# Server" are kept as keys with an empty value.
func ParseInfo(text string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			out[line] = ""
			continue
		}
		if i := strings.IndexByte(line, ':'); i >= 0 {
			out[line[:i]] = line[i+1:]
		}
	}
	return out
}
