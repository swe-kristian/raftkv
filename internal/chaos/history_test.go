// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package chaos

import "testing"

func hist(ops ...Op) *History {
	h := &History{Ops: ops}
	for i := range h.Ops {
		h.Ops[i].ID = i
	}
	return h
}

func TestCheckSequential(t *testing.T) {
	h := hist(
		Op{Kind: OpSet, Key: "k", Value: "1", Call: 0, Return: 1},
		Op{Kind: OpGet, Key: "k", Value: "1", Call: 2, Return: 3},
	)
	if err := h.Check(); err != nil {
		t.Fatalf("sequential history rejected: %v", err)
	}
}

func TestCheckOverlappingReadAfterWrite(t *testing.T) {
	h := hist(
		Op{Kind: OpSet, Key: "k", Value: "1", Call: 0, Return: 10},
		Op{Kind: OpGet, Key: "k", Value: "1", Call: 2, Return: 8},
	)
	if err := h.Check(); err != nil {
		t.Fatalf("overlapping read-after-write rejected: %v", err)
	}
}

func TestCheckStaleRead(t *testing.T) {
	h := hist(
		Op{Kind: OpGet, Key: "k", Value: "", Call: 0, Return: 5},
		Op{Kind: OpSet, Key: "k", Value: "1", Call: 2, Return: 8},
	)
	if err := h.Check(); err != nil {
		t.Fatalf("read before overlapping write rejected: %v", err)
	}
}

func TestCheckRejectsStaleValue(t *testing.T) {
	h := hist(
		Op{Kind: OpSet, Key: "k", Value: "1", Call: 0, Return: 1},
		Op{Kind: OpSet, Key: "k", Value: "2", Call: 2, Return: 3},
		Op{Kind: OpGet, Key: "k", Value: "1", Call: 4, Return: 5},
	)
	h.Debug = true
	if err := h.Check(); err == nil {
		t.Fatal("stale read after two ordered writes was accepted")
	}
}

func TestCheckRejectsImpossibleRead(t *testing.T) {
	h := hist(
		Op{Kind: OpGet, Key: "k", Value: "1", Call: 0, Return: 10},
		Op{Kind: OpSet, Key: "k", Value: "2", Call: 2, Return: 8},
		Op{Kind: OpGet, Key: "k", Value: "1", Call: 11, Return: 12},
	)
	if err := h.Check(); err == nil {
		t.Fatal("read that skipped an overlapping write was accepted")
	}
}

func TestCheckEmpty(t *testing.T) {
	h := &History{}
	if err := h.Check(); err != nil {
		t.Fatalf("empty history rejected: %v", err)
	}
}
