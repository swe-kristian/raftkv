// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package chaos contains the pieces the chaos harness needs to decide whether
// a replicated history is linearizable and to interpose a controllable TCP
// proxy between cluster nodes.
package chaos

import (
	"fmt"
	"sort"
	"strings"
)

// OpKind distinguishes a read from a write in a recorded history.
type OpKind int

const (
	// OpGet reads a key.
	OpGet OpKind = iota
	// OpSet writes a key.
	OpSet
)

// Op is one completed client operation with its call and return times.
type Op struct {
	ID   int
	Kind OpKind
	Key  string
	// Value is the value read by a GET or written by a SET.
	Value string
	// Call and Return are nanosecond timestamps.
	Call   int64
	Return int64
}

// History is a set of operations. The checker uses the real-time order
// implied by call and return timestamps.
type History struct {
	Ops []Op
	// Debug prints each linearization step when true. It is for tests and
	// diagnosis, not for production use.
	Debug bool
}

// Add appends an operation and assigns its ID.
func (h *History) Add(kind OpKind, key, value string, call, ret int64) {
	h.Ops = append(h.Ops, Op{ID: len(h.Ops), Kind: kind, Key: key, Value: value, Call: call, Return: ret})
}

// Check returns nil when the history is linearizable for a key-value store
// whose values are strings. It enumerates total orders of the operations that
// respect real time: an operation that returns before another is called must
// be linearized first. The search is exponential in the number of overlapping
// operations, so keep histories small and use the expansion budget as a guard.
func (h *History) Check() error {
	n := len(h.Ops)
	if n == 0 {
		return nil
	}
	if n > 24 {
		return fmt.Errorf("history has %d operations; the checker supports at most 24", n)
	}
	before := make([]uint64, n)
	for i := range h.Ops {
		if h.Ops[i].Return < h.Ops[i].Call {
			return fmt.Errorf("op %d returns before it is called", h.Ops[i].ID)
		}
		for j := range h.Ops {
			if i != j && h.Ops[j].Return < h.Ops[i].Call {
				before[i] |= 1 << uint(j)
			}
		}
	}
	state := map[string]string{}
	memo := map[string]bool{}
	expansions := 0
	const maxExpansions = 750000
	budgetExceeded := false
	var order []int
	var dfs func(used uint64) bool
	dfs = func(used uint64) bool {
		if used == 1<<uint(n)-1 {
			return true
		}
		key := fmt.Sprintf("%d|%s", used, stateKey(state))
		if v, ok := memo[key]; ok {
			return v
		}
		expansions++
		if expansions > maxExpansions {
			budgetExceeded = true
			return false
		}
		for i := range h.Ops {
			bit := uint64(1) << uint(i)
			if used&bit != 0 {
				continue
			}
			// Every operation that returned before this one was called
			// must already be in the linearization.
			if before[i]&^used != 0 {
				continue
			}
			op := h.Ops[i]
			if op.Kind == OpGet && state[op.Key] != op.Value {
				continue
			}
			prev, had := state[op.Key]
			if op.Kind == OpSet {
				state[op.Key] = op.Value
			}
			order = append(order, i)
			if dfs(used | bit) {
				return true
			}
			order = order[:len(order)-1]
			if op.Kind == OpSet {
				if had {
					state[op.Key] = prev
				} else {
					delete(state, op.Key)
				}
			}
		}
		memo[key] = false
		return false
	}
	ok := dfs(0)
	if h.Debug && ok {
		fmt.Printf("linearization order:")
		for _, id := range order {
			fmt.Printf(" %d", id)
		}
		fmt.Println()
	}
	if budgetExceeded {
		return fmt.Errorf("linearizability search exceeded %d expansions; reduce the history size", maxExpansions)
	}
	if !ok {
		return fmt.Errorf("history is not linearizable (%d operations)", n)
	}
	return nil
}

func stateKey(state map[string]string) string {
	keys := make([]string, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%s;", k, state[k])
	}
	return b.String()
}
