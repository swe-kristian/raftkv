// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/store"
)

// Command describes one supported command. Arity follows the Redis
// convention: a positive value is the exact argument count including the
// name, a negative value is a minimum.
type Command struct {
	Name     string
	Summary  string
	Arity    int
	ReadOnly bool
	// validate checks syntax at request time so a malformed command never
	// reaches the log. The same parse runs again at apply time.
	validate func(args []string) error
	// read serves a read-only command from the local store, which the caller
	// has already brought to a linearizable index.
	read func(st *store.Store, args []string) resp.Value
	// apply is the deterministic state transition for a write command.
	apply func(st *store.Store, args []string) resp.Value
}

var (
	errSyntax       = errors.New("ERR syntax error")
	errNotInt       = errors.New("ERR value is not an integer or out of range")
	errOverflow     = errors.New("ERR increment or decrement would overflow")
	errInvalidTTL   = errors.New("ERR invalid expire time in 'set' command")
	errNoOperator   = errors.New("ERR NX and XX, GT or LT options at the same time are not compatible")
	errShuttingDown = errors.New("ERR server is shutting down")
	errInternal     = errors.New("ERR internal error")

	// errSkip aborts a store.Update without writing; the reply is decided by
	// the command, for example a nil bulk for SET NX on an existing key.
	errSkip = errors.New("server: conditional not met")

	errNotIntValue   = errors.New("server: value is not an integer")
	errOverflowValue = errors.New("server: integer overflow")
)

// Commands is the dispatch table, keyed by upper-case name.
var Commands = map[string]*Command{}

func register(c *Command) { Commands[c.Name] = c }

func init() {
	register(&Command{Name: "GET", Summary: "Get the value of a key", Arity: 2, ReadOnly: true, read: cmdGet})
	register(&Command{Name: "SET", Summary: "Set the string value of a key", Arity: -3, validate: validateSet, apply: applySet})
	register(&Command{Name: "DEL", Summary: "Delete one or more keys", Arity: -2, apply: applyDel})
	register(&Command{Name: "EXISTS", Summary: "Count keys that exist", Arity: -2, ReadOnly: true, read: cmdExists})
	register(&Command{Name: "KEYS", Summary: "List keys matching a glob pattern", Arity: 2, ReadOnly: true, read: cmdKeys})
	register(&Command{Name: "TYPE", Summary: "Return the type of a key", Arity: 2, ReadOnly: true, read: cmdType})
	register(&Command{Name: "EXPIRE", Summary: "Set a key's time to live in seconds", Arity: -3, validate: validateExpire, apply: applyExpire})
	register(&Command{Name: "PEXPIRE", Summary: "Set a key's time to live in milliseconds", Arity: -3, validate: validateExpire, apply: applyExpire})
	register(&Command{Name: "TTL", Summary: "Get the time to live for a key in seconds", Arity: 2, ReadOnly: true, read: cmdTTL})
	register(&Command{Name: "PTTL", Summary: "Get the time to live for a key in milliseconds", Arity: 2, ReadOnly: true, read: cmdTTL})
	register(&Command{Name: "PERSIST", Summary: "Remove the expiration from a key", Arity: 2, apply: applyPersist})
	register(&Command{Name: "INCR", Summary: "Increment the integer value of a key by one", Arity: 2, apply: applyIncr})
	register(&Command{Name: "DECR", Summary: "Decrement the integer value of a key by one", Arity: 2, apply: applyIncr})
	register(&Command{Name: "INCRBY", Summary: "Increment the integer value of a key", Arity: 3, validate: validateIncrby, apply: applyIncr})
	register(&Command{Name: "DECRBY", Summary: "Decrement the integer value of a key", Arity: 3, validate: validateIncrby, apply: applyIncr})
	register(&Command{Name: "MGET", Summary: "Get the values of one or more keys", Arity: -2, ReadOnly: true, read: cmdMGet})
	register(&Command{Name: "MSET", Summary: "Set multiple keys to multiple values", Arity: -3, validate: validateMSet, apply: applyMSet})
	register(&Command{Name: "DBSIZE", Summary: "Return the number of keys in the database", Arity: 1, ReadOnly: true, read: cmdDBSize})
	register(&Command{Name: "FLUSHDB", Summary: "Remove all keys from the current database", Arity: -1, validate: validateFlush, apply: applyFlush})
	register(&Command{Name: "PING", Summary: "Ping the server", Arity: -1})
	register(&Command{Name: "ECHO", Summary: "Echo the given string", Arity: 2})
	register(&Command{Name: "QUIT", Summary: "Close the connection", Arity: 1})
	register(&Command{Name: "INFO", Summary: "Get information and statistics about the server", Arity: -1})
	register(&Command{Name: "COMMAND", Summary: "Get command documentation", Arity: -1})
	register(&Command{Name: "ASKING", Summary: "Signal that the next command follows an ASK redirect", Arity: 1})
}

// ArityOK reports whether argc satisfies the command's arity rule.
func (c *Command) ArityOK(argc int) bool {
	if c.Arity >= 0 {
		return argc == c.Arity
	}
	return argc >= -c.Arity
}

func arityError(name string) error {
	return errors.New("ERR wrong number of arguments for '" + strings.ToLower(name) + "' command")
}

func unknownCommand(args []string) resp.Value {
	var b strings.Builder
	b.WriteString("ERR unknown command '")
	b.WriteString(args[0])
	b.WriteString("', with args beginning with: ")
	for _, a := range args[1:] {
		b.WriteByte('\'')
		b.WriteString(a)
		b.WriteString("', ")
	}
	return resp.NewError(strings.TrimSuffix(b.String(), ", "))
}

func parseKeys(args []string) [][]byte {
	keys := make([][]byte, len(args))
	for i, a := range args {
		keys[i] = []byte(a)
	}
	return keys
}

// parseInt mirrors Redis's string2ll: an optional minus sign followed by
// digits, no whitespace, no plus sign, no leading zeros beyond "0" itself.
func parseInt(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	i := 0
	if s[0] == '-' {
		i++
		if len(s) == 1 {
			return 0, false
		}
	}
	if len(s)-i > 1 && s[i] == '0' {
		return 0, false
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// setParams is the parsed form of SET. deadline is an absolute expiry for
// EXAT and PXAT; ttl is relative.
type setParams struct {
	ttl      time.Duration
	deadline time.Time
	keepTTL  bool
	nx, xx   bool
}

func validateSet(args []string) error {
	_, _, _, err := parseSet(args)
	return err
}

func parseSet(args []string) (key, value []byte, p setParams, err error) {
	key, value = []byte(args[1]), []byte(args[2])
	seen := map[string]bool{}
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		if seen[opt] {
			return nil, nil, p, errSyntax
		}
		seen[opt] = true
		switch opt {
		case "NX":
			p.nx = true
		case "XX":
			p.xx = true
		case "KEEPTTL":
			p.keepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(args) {
				return nil, nil, p, errSyntax
			}
			n, ok := parseInt(args[i+1])
			if !ok || n <= 0 {
				return nil, nil, p, errInvalidTTL
			}
			i++
			switch opt {
			case "EX":
				p.ttl = time.Duration(n) * time.Second
			case "PX":
				p.ttl = time.Duration(n) * time.Millisecond
			case "EXAT":
				p.deadline = time.Unix(n, 0)
			case "PXAT":
				p.deadline = time.UnixMilli(n)
			}
		default:
			return nil, nil, p, errSyntax
		}
	}
	if p.nx && p.xx || p.keepTTL && (!p.deadline.IsZero() || p.ttl != 0) {
		return nil, nil, p, errSyntax
	}
	return key, value, p, nil
}

func applySet(st *store.Store, args []string) resp.Value {
	key, value, p, err := parseSet(args)
	if err != nil {
		return resp.NewError(err.Error())
	}
	err = st.Update(key, func(cur store.Value, ok bool) (store.Value, error) {
		if (p.nx && ok) || (p.xx && !ok) {
			return store.Value{}, errSkip
		}
		next := store.Value{Data: value}
		switch {
		case p.keepTTL:
			next.ExpiresAt = cur.ExpiresAt
		case p.ttl > 0:
			next.ExpiresAt = store.Now().Add(p.ttl).UnixNano()
		case !p.deadline.IsZero():
			if !p.deadline.After(store.Now()) {
				return store.Value{}, errSkip
			}
			next.ExpiresAt = p.deadline.UnixNano()
		}
		return next, nil
	})
	switch {
	case errors.Is(err, errSkip):
		return resp.NewNullBulk()
	case err != nil:
		return resp.NewError(errInternal.Error())
	}
	return resp.OK()
}

func applyDel(st *store.Store, args []string) resp.Value {
	n := 0
	for _, k := range parseKeys(args[1:]) {
		if st.Delete(k) {
			n++
		}
	}
	return resp.NewInt(int64(n))
}

func cmdGet(st *store.Store, args []string) resp.Value {
	v, ok := st.Get([]byte(args[1]))
	if !ok {
		return resp.NewNullBulk()
	}
	return resp.NewBulk(v)
}

func cmdExists(st *store.Store, args []string) resp.Value {
	return resp.NewInt(int64(st.Exists(parseKeys(args[1:])...)))
}

func cmdKeys(st *store.Store, args []string) resp.Value {
	keys := st.Keys(args[1], 0)
	elems := make([]resp.Value, 0, len(keys))
	for _, k := range keys {
		elems = append(elems, resp.NewBulk(k))
	}
	return resp.NewArray(elems)
}

func cmdType(st *store.Store, args []string) resp.Value {
	return resp.NewSimple(st.Type([]byte(args[1])))
}

func cmdTTL(st *store.Store, args []string) resp.Value {
	_, ttl, ok := st.GetWithTTL([]byte(args[1]))
	switch {
	case !ok:
		return resp.NewInt(-2)
	case ttl == 0:
		return resp.NewInt(-1)
	}
	if args[0] == "TTL" {
		return resp.NewInt(int64((ttl + 500*time.Millisecond) / time.Second))
	}
	return resp.NewInt(ttl.Milliseconds())
}

// expireParams is the parsed form of EXPIRE and PEXPIRE.
type expireParams struct {
	ttl            time.Duration
	nx, xx, gt, lt bool
}

func validateExpire(args []string) error {
	_, err := parseExpire(args)
	return err
}

func parseExpire(args []string) (expireParams, error) {
	var p expireParams
	n, ok := parseInt(args[2])
	if !ok {
		return p, errNotInt
	}
	if args[0] == "PEXPIRE" {
		p.ttl = time.Duration(n) * time.Millisecond
	} else {
		p.ttl = time.Duration(n) * time.Second
	}
	for _, a := range args[3:] {
		switch strings.ToUpper(a) {
		case "NX":
			if p.nx || p.xx {
				return p, errNoOperator
			}
			p.nx = true
		case "XX":
			if p.nx || p.xx {
				return p, errNoOperator
			}
			p.xx = true
		case "GT":
			if p.gt || p.lt {
				return p, errNoOperator
			}
			p.gt = true
		case "LT":
			if p.gt || p.lt {
				return p, errNoOperator
			}
			p.lt = true
		default:
			return p, errSyntax
		}
	}
	return p, nil
}

// applyExpire follows Redis 7: a non-positive TTL deletes the key, GT and
// LT compare against the existing deadline where a persistent key counts
// as no deadline, so both set the TTL on a persistent key.
func applyExpire(st *store.Store, args []string) resp.Value {
	p, err := parseExpire(args)
	if err != nil {
		return resp.NewError(err.Error())
	}
	key := []byte(args[1])
	err = st.Update(key, func(cur store.Value, ok bool) (store.Value, error) {
		if !ok {
			return store.Value{}, errSkip
		}
		if p.nx && cur.ExpiresAt != 0 || p.xx && cur.ExpiresAt == 0 {
			return store.Value{}, errSkip
		}
		if cur.ExpiresAt != 0 {
			remaining := time.Unix(0, cur.ExpiresAt).Sub(store.Now())
			if p.gt && p.ttl <= remaining || p.lt && p.ttl >= remaining {
				return store.Value{}, errSkip
			}
		}
		cur.ExpiresAt = store.Now().Add(p.ttl).UnixNano()
		return cur, nil
	})
	if err != nil {
		if errors.Is(err, errSkip) {
			return resp.NewInt(0)
		}
		return resp.NewError(errInternal.Error())
	}
	if p.ttl <= 0 {
		st.Delete(key)
	}
	return resp.NewInt(1)
}

func applyPersist(st *store.Store, args []string) resp.Value {
	if st.Persist([]byte(args[1])) {
		return resp.NewInt(1)
	}
	return resp.NewInt(0)
}

func validateIncrby(args []string) error {
	if _, ok := parseInt(args[2]); !ok {
		return errNotInt
	}
	return nil
}

func applyIncr(st *store.Store, args []string) resp.Value {
	var delta int64 = 1
	switch args[0] {
	case "DECR":
		delta = -1
	case "INCRBY":
		delta, _ = parseInt(args[2])
	case "DECRBY":
		delta, _ = parseInt(args[2])
		delta = -delta
	}
	var out int64
	err := st.Update([]byte(args[1]), func(cur store.Value, ok bool) (store.Value, error) {
		n := int64(0)
		if ok {
			parsed, valid := parseInt(string(cur.Data))
			if !valid {
				return store.Value{}, errNotIntValue
			}
			n = parsed
		}
		sum := n + delta
		if (delta > 0 && sum < n) || (delta < 0 && sum > n) {
			return store.Value{}, errOverflowValue
		}
		out = sum
		cur.Data = []byte(strconv.FormatInt(sum, 10))
		return cur, nil
	})
	switch {
	case errors.Is(err, errNotIntValue):
		return resp.NewError(errNotInt.Error())
	case errors.Is(err, errOverflowValue):
		return resp.NewError(errOverflow.Error())
	case err != nil:
		return resp.NewError(errInternal.Error())
	}
	return resp.NewInt(out)
}

func cmdMGet(st *store.Store, args []string) resp.Value {
	elems := make([]resp.Value, 0, len(args)-1)
	for _, k := range args[1:] {
		if v, ok := st.Get([]byte(k)); ok {
			elems = append(elems, resp.NewBulk(v))
		} else {
			elems = append(elems, resp.NewNullBulk())
		}
	}
	return resp.NewArray(elems)
}

func validateMSet(args []string) error {
	if len(args)%2 != 1 {
		return arityError("mset")
	}
	return nil
}

func applyMSet(st *store.Store, args []string) resp.Value {
	for i := 1; i+1 < len(args); i += 2 {
		st.Set([]byte(args[i]), []byte(args[i+1]), 0)
	}
	return resp.OK()
}

func cmdDBSize(st *store.Store, _ []string) resp.Value {
	return resp.NewInt(int64(st.DBSize()))
}

func validateFlush(args []string) error {
	for _, a := range args[1:] {
		switch strings.ToUpper(a) {
		case "ASYNC", "SYNC":
		default:
			return errSyntax
		}
	}
	return nil
}

func applyFlush(st *store.Store, _ []string) resp.Value {
	st.Flush()
	return resp.OK()
}
