// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadValueKinds(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want Value
	}{
		{"simple", "+OK\r\n", OK()},
		{"error", "-MOVED 2 127.0.0.1:8002\r\n", NewError("MOVED 2 127.0.0.1:8002")},
		{"integer", ":-7\r\n", NewInt(-7)},
		{"bulk binary", "$5\r\na\r\nb\x00\r\n", NewBulk([]byte("a\r\nb\x00"))},
		{"nil bulk", "$-1\r\n", NewNullBulk()},
		{"empty bulk", "$0\r\n\r\n", NewBulkString("")},
		{"nil array", "*-1\r\n", NewNullArray()},
		{"empty array", "*0\r\n", NewArray([]Value{})},
		{"array", "*3\r\n$1\r\na\r\n:1\r\n*1\r\n+X\r\n", NewArray([]Value{NewBulkString("a"), NewInt(1), NewArray([]Value{NewSimple("X")})})},
		{"bare lf", "+PONG\n", NewSimple("PONG")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(strings.NewReader(tc.in), Limits{})
			got, err := r.ReadValue()
			if err != nil {
				t.Fatalf("ReadValue: %v", err)
			}
			if !equal(got, tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			if r.Buffered() != 0 {
				t.Fatalf("%d bytes left unread", r.Buffered())
			}
		})
	}
}

func TestReadValueErrors(t *testing.T) {
	tests := []struct {
		name string
		in   string
		lim  Limits
		want error
	}{
		{"unknown marker", "%x\r\n", Limits{}, ErrBadType},
		{"bad integer", ":abc\r\n", Limits{}, ErrBadLength},
		{"bad length", "$abc\r\n", Limits{}, ErrBadLength},
		{"bulk too large", "$100\r\n", Limits{MaxBulk: 10}, ErrTooLarge},
		{"array too large", "*100\r\n", Limits{MaxArray: 3}, ErrTooLarge},
		{"missing crlf", "$2\r\nabXX", Limits{}, ErrBadLength},
		{"truncated bulk", "$5\r\nab", Limits{}, io.ErrUnexpectedEOF},
		{"nested too deep", strings.Repeat("*1\r\n", 200), Limits{MaxDepth: 32}, ErrTooLarge},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewReader(strings.NewReader(tc.in), tc.lim).ReadValue()
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestReadCommand(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"array of bulks", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nv w\r\n", []string{"SET", "k", "v w"}},
		{"inline", "  SET   k v  \r\n", []string{"SET", "k", "v"}},
		{"inline empty", "\r\n", []string{}},
		{"empty array", "*0\r\n", []string{}},
		{"nil array", "*-1\r\n", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewReader(strings.NewReader(tc.in), Limits{}).ReadCommand()
			if err != nil {
				t.Fatalf("ReadCommand: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got %q, want %q", got, tc.want)
				}
			}
		})
	}
	if _, err := NewReader(strings.NewReader("*1\r\n:1\r\n"), Limits{}).ReadCommand(); !errors.Is(err, ErrBadBulk) {
		t.Fatalf("non-bulk argument: got %v, want ErrBadBulk", err)
	}
	if _, err := NewReader(strings.NewReader("+OK\r\n"), Limits{}).ReadCommand(); !errors.Is(err, ErrBadType) {
		t.Fatalf("non-array command: got %v, want ErrBadType", err)
	}
}

func TestPipelinedCommands(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(EncodeCommand([]string{"PING"}))
	buf.Write(EncodeCommand([]string{"GET", "k"}))
	buf.Write([]byte("INLINE a b\n"))
	r := NewReader(&buf, Limits{})
	for i := 0; i < 3; i++ {
		args, err := r.ReadCommand()
		if err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
		if len(args) == 0 {
			t.Fatalf("command %d parsed empty", i)
		}
	}
	if _, err := r.ReadCommand(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestEncodeRoundTrip(t *testing.T) {
	vals := []Value{
		OK(), NewError("ERR x"), NewInt(42), NewBulkString(""), NewBulk([]byte("\r\n\x00")),
		NewNullBulk(), NewNullArray(), NewArray([]Value{}), NewArray([]Value{NewInt(1), NewArray([]Value{NewBulkString("d")})}),
	}
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	for _, v := range vals {
		if err := WriteValue(w, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(EncodeCommand([]string{"A", "B C"})) == 0 {
		t.Fatal("EncodeCommand returned nothing")
	}
	r := NewReader(bytes.NewReader(buf.Bytes()), Limits{})
	for _, want := range vals {
		got, err := r.ReadValue()
		if err != nil {
			t.Fatalf("ReadValue: %v", err)
		}
		if !equal(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
}

func TestUnknownKindEncodesAsError(t *testing.T) {
	out := Encode(Value{Kind: Kind(200)})
	if !strings.HasPrefix(string(out), "-ERR") {
		t.Fatalf("got %q", out)
	}
}

func equal(a, b Value) bool {
	if a.Kind != b.Kind || a.Str != b.Str || a.Int != b.Int || a.Null != b.Null {
		return false
	}
	if len(a.Elems) != len(b.Elems) {
		return false
	}
	for i := range a.Elems {
		if !equal(a.Elems[i], b.Elems[i]) {
			return false
		}
	}
	return true
}

func FuzzReadValue(f *testing.F) {
	seeds := []string{
		"+OK\r\n", "-ERR bad\r\n", ":123\r\n", "$5\r\nhello\r\n", "$-1\r\n", "*-1\r\n", "*0\r\n",
		"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", "*1\r\n*1\r\n$1\r\nx\r\n", "PING\r\n", "SET k v\r\n",
		"$3\r\nab", ":x\r\n", "$x\r\n", "*x\r\n", "%\r\n", "$1\r\na", strings.Repeat("*1\r\n", 40),
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data), Limits{MaxBulk: 1 << 16, MaxArray: 1024, MaxDepth: 32})
		var out bytes.Buffer
		w := bufio.NewWriter(&out)
		for i := 0; i < 64; i++ {
			v, err := r.ReadValue()
			if err != nil {
				if errors.Is(err, io.EOF) && i > 0 {
					return
				}
				if isProtocolError(err) {
					return
				}
				t.Fatalf("unexpected error class: %v", err)
			}
			if err := WriteValue(w, v); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func FuzzReadCommand(f *testing.F) {
	seeds := []string{"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n", "GET k\r\n", "*0\r\n", "*-1\r\n", "*1\r\n+x\r\n", "*2000000000\r\n", "   \r\n"}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data), Limits{MaxBulk: 1 << 16, MaxArray: 1024})
		for i := 0; i < 64; i++ {
			args, err := r.ReadCommand()
			if err != nil {
				if errors.Is(err, io.EOF) && i > 0 {
					return
				}
				if isProtocolError(err) {
					return
				}
				t.Fatalf("unexpected error class: %v", err)
			}
			for _, a := range args {
				if len(a) > 1<<16 {
					t.Fatalf("argument exceeded limit: %d", len(a))
				}
			}
		}
	})
}

func isProtocolError(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, ErrBadType) || errors.Is(err, ErrBadLength) || errors.Is(err, ErrTooLarge) || errors.Is(err, ErrBadBulk)
}
