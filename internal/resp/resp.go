// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package resp implements the RESP2 wire protocol: a streaming parser for
// clients, an encoder for servers, and a command reader that accepts both
// array-of-bulk and inline commands. Bounds on bulk sizes and argument
// counts keep a hostile peer from allocating without limit.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Kind is a RESP2 type marker.
type Kind uint8

const (
	// Simple covers status replies such as +OK.
	Simple Kind = iota + 1
	// Error covers -ERR messages.
	Error
	// Integer covers :n replies.
	Integer
	// Bulk covers $len binary-safe strings; Str is empty and Null is set
	// for $-1.
	Bulk
	// Array covers *n aggregates; Null is set for *-1.
	Array
)

// String implements fmt.Stringer for logs.
func (k Kind) String() string {
	switch k {
	case Simple:
		return "simple"
	case Error:
		return "error"
	case Integer:
		return "integer"
	case Bulk:
		return "bulk"
	case Array:
		return "array"
	default:
		return "unknown"
	}
}

// Value is one RESP2 value.
type Value struct {
	Kind  Kind
	Str   string
	Int   int64
	Elems []Value
	// Null marks a nil bulk or nil array.
	Null bool
}

// Protocol errors. A server must close the connection after one of these
// because the stream position is no longer trustworthy.
var (
	ErrBadType   = errors.New("resp: unknown type marker")
	ErrBadLength = errors.New("resp: malformed length")
	ErrTooLarge  = errors.New("resp: value exceeds the configured limit")
	ErrBadBulk   = errors.New("resp: expected a bulk string in a command")
	ErrInline    = errors.New("resp: inline commands are limited to 64 KiB")
)

// Limits bound what the parser will accept.
type Limits struct {
	// MaxBulk is the largest accepted bulk string. Zero means 64 MiB.
	MaxBulk int
	// MaxArray is the largest accepted array length. Zero means 1 MiB
	// elements, which is still bounded by MaxBulk per element.
	MaxArray int
	// MaxDepth bounds nested arrays. Zero means 128.
	MaxDepth int
}

func (l Limits) withDefaults() Limits {
	if l.MaxBulk <= 0 {
		l.MaxBulk = 64 << 20
	}
	if l.MaxArray <= 0 {
		l.MaxArray = 1 << 20
	}
	if l.MaxDepth <= 0 {
		l.MaxDepth = 128
	}
	return l
}

// OK is the +OK status reply.
func OK() Value { return Value{Kind: Simple, Str: "OK"} }

// NewSimple builds a status reply.
func NewSimple(s string) Value { return Value{Kind: Simple, Str: s} }

// NewError builds an error reply. The message must start with a word such
// as ERR or MOVED; the caller decides the code.
func NewError(s string) Value { return Value{Kind: Error, Str: s} }

// NewErrorf builds an error reply from a format string.
func NewErrorf(format string, args ...any) Value {
	return Value{Kind: Error, Str: fmt.Sprintf(format, args...)}
}

// NewInt builds an integer reply.
func NewInt(n int64) Value { return Value{Kind: Integer, Int: n} }

// NewBulk builds a bulk string reply. Nil data encodes as a nil bulk.
func NewBulk(b []byte) Value {
	if b == nil {
		return Value{Kind: Bulk, Null: true}
	}
	return Value{Kind: Bulk, Str: string(b)}
}

// NewBulkString builds a bulk string reply from a string.
func NewBulkString(s string) Value { return Value{Kind: Bulk, Str: s} }

// NewNullBulk builds a $-1 reply, which clients see as a missing key.
func NewNullBulk() Value { return Value{Kind: Bulk, Null: true} }

// NewArray builds an array reply. A nil slice encodes as a nil array, so
// pass an empty non-nil slice for an empty array.
func NewArray(vs []Value) Value { return Value{Kind: Array, Elems: vs} }

// NewNullArray builds a *-1 reply.
func NewNullArray() Value { return Value{Kind: Array, Null: true} }

// IsNull reports whether v is a nil bulk or nil array.
func (v Value) IsNull() bool { return v.Null }

// Text returns the string payload of simple, error, and bulk values.
func (v Value) Text() string { return v.Str }

// Reader parses RESP2 values from a stream.
type Reader struct {
	r   *bufio.Reader
	lim Limits
}

// NewReader wraps r. A nil limits uses the defaults.
func NewReader(r io.Reader, lim Limits) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 32<<10), lim: lim.withDefaults()}
}

// Buffered reports how many bytes are already read but not consumed. The
// server uses it to decide when a pipeline is drained and the writer must
// be flushed.
func (r *Reader) Buffered() int { return r.r.Buffered() }

// ReadValue parses one value. Nested arrays recurse up to MaxDepth.
func (r *Reader) ReadValue() (Value, error) {
	return r.readValue(0)
}

func (r *Reader) readValue(depth int) (Value, error) {
	if depth > r.lim.MaxDepth {
		return Value{}, ErrTooLarge
	}
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, ErrBadType
	}
	marker, body := line[0], line[1:]
	switch marker {
	case '+':
		return Value{Kind: Simple, Str: string(body)}, nil
	case '-':
		return Value{Kind: Error, Str: string(body)}, nil
	case ':':
		n, err := strconv.ParseInt(string(body), 10, 64)
		if err != nil {
			return Value{}, fmt.Errorf("%w: integer %q", ErrBadLength, body)
		}
		return Value{Kind: Integer, Int: n}, nil
	case '$':
		n, err := parseLength(body)
		if err != nil {
			return Value{}, err
		}
		if n < 0 {
			return Value{Kind: Bulk, Null: true}, nil
		}
		if n > int64(r.lim.MaxBulk) {
			return Value{}, fmt.Errorf("%w: bulk of %d bytes", ErrTooLarge, n)
		}
		data := make([]byte, n+2)
		if _, err := io.ReadFull(r.r, data); err != nil {
			return Value{}, fmt.Errorf("resp: read bulk payload: %w", err)
		}
		if err := checkCRLF(data[n:]); err != nil {
			return Value{}, err
		}
		return Value{Kind: Bulk, Str: string(data[:n])}, nil
	case '*':
		n, err := parseLength(body)
		if err != nil {
			return Value{}, err
		}
		if n < 0 {
			return Value{Kind: Array, Null: true}, nil
		}
		if n > int64(r.lim.MaxArray) {
			return Value{}, fmt.Errorf("%w: array of %d elements", ErrTooLarge, n)
		}
		elems := make([]Value, 0, n)
		for i := int64(0); i < n; i++ {
			e, err := r.readValue(depth + 1)
			if err != nil {
				return Value{}, err
			}
			elems = append(elems, e)
		}
		return Value{Kind: Array, Elems: elems}, nil
	default:
		return Value{}, fmt.Errorf("%w: %q", ErrBadType, marker)
	}
}

// ReadCommand parses one client command. Redis accepts an array of bulk
// strings or an inline line; anything else is a protocol error. A line that
// opens with a RESP type marker is a bare value, not a command, and is
// rejected because treating it as inline text would run "+OK" as a command.
func (r *Reader) ReadCommand() ([]string, error) {
	b, err := r.r.Peek(1)
	if err != nil {
		return nil, err
	}
	if b[0] != '*' {
		if b[0] == '+' || b[0] == '-' || b[0] == ':' || b[0] == '$' {
			return nil, fmt.Errorf("%w: %q starts a RESP value, not a command", ErrBadType, b[0])
		}
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if len(line) > 64<<10 {
			return nil, ErrInline
		}
		return splitInline(line), nil
	}
	v, err := r.ReadValue()
	if err != nil {
		return nil, err
	}
	if v.Kind != Array {
		return nil, fmt.Errorf("%w: command must be an array, got %s", ErrBadType, v.Kind)
	}
	if v.Null {
		return nil, nil
	}
	args := make([]string, len(v.Elems))
	for i := range v.Elems {
		if v.Elems[i].Kind != Bulk {
			return nil, fmt.Errorf("%w: argument %d is %s", ErrBadBulk, i, v.Elems[i].Kind)
		}
		args[i] = v.Elems[i].Str
	}
	return args, nil
}

func (r *Reader) readLine() ([]byte, error) {
	line, err := r.r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	line = bytes.TrimRight(line, "\r\n")
	if len(line) > r.lim.MaxBulk {
		return nil, fmt.Errorf("%w: line of %d bytes", ErrTooLarge, len(line))
	}
	return line, nil
}

func checkCRLF(tail []byte) error {
	if tail[1] != '\n' || tail[0] != '\r' {
		if tail[1] == '\n' && tail[0] != '\r' {
			// A bare LF after the payload is accepted for interoperability
			// with lenient clients, matching Redis.
			return nil
		}
		return ErrBadLength
	}
	return nil
}

func parseLength(body []byte) (int64, error) {
	n, err := strconv.ParseInt(string(body), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: length %q", ErrBadLength, body)
	}
	return n, nil
}

// splitInline breaks an inline command on whitespace. Quoting is not
// supported; clients that need spaces in arguments send arrays of bulks.
func splitInline(line []byte) []string {
	fields := strings.Fields(string(line))
	if fields == nil {
		return []string{}
	}
	return fields
}

// Encode returns the wire bytes for v.
func Encode(v Value) []byte {
	var b bytes.Buffer
	writeValue(&b, v)
	return b.Bytes()
}

// WriteValue encodes v to w without flushing.
func WriteValue(w *bufio.Writer, v Value) error {
	b := &bytes.Buffer{}
	writeValue(b, v)
	_, err := w.Write(b.Bytes())
	return err
}

func writeValue(b *bytes.Buffer, v Value) {
	switch v.Kind {
	case Simple:
		b.WriteString("+" + v.Str + "\r\n")
	case Error:
		b.WriteString("-" + v.Str + "\r\n")
	case Integer:
		b.WriteByte(':')
		b.WriteString(strconv.FormatInt(v.Int, 10))
		b.WriteString("\r\n")
	case Bulk:
		if v.Null {
			b.WriteString("$-1\r\n")
			return
		}
		b.WriteString("$" + strconv.Itoa(len(v.Str)) + "\r\n" + v.Str + "\r\n")
	case Array:
		if v.Null {
			b.WriteString("*-1\r\n")
			return
		}
		b.WriteString("*" + strconv.Itoa(len(v.Elems)) + "\r\n")
		for i := range v.Elems {
			writeValue(b, v.Elems[i])
		}
	default:
		// Unknown kinds cannot be produced by the parser; encode them as an
		// error so a bug surfaces at the client instead of corrupting the stream.
		b.WriteString("-ERR internal: unknown resp kind\r\n")
	}
}

// EncodeCommand builds an array-of-bulks command.
func EncodeCommand(args []string) []byte {
	elems := make([]Value, len(args))
	for i, a := range args {
		elems[i] = NewBulkString(a)
	}
	return Encode(NewArray(elems))
}
