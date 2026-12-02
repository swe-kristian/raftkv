// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"sort"
)

// degree is the minimum number of children of an internal node. Nodes hold
// between degree-1 and 2*degree-1 items.
const degree = 32

const maxItems = 2*degree - 1

type item struct {
	key   []byte
	value Value
}

type node struct {
	items    []item
	children []*node
	leaf     bool
}

// search returns the first index whose key is >= key, and whether it is an
// exact match.
func (n *node) search(key []byte) (int, bool) {
	i := sort.Search(len(n.items), func(i int) bool {
		return bytes.Compare(n.items[i].key, key) >= 0
	})
	return i, i < len(n.items) && bytes.Equal(n.items[i].key, key)
}

func (n *node) max() item {
	cur := n
	for !cur.leaf {
		cur = cur.children[len(cur.children)-1]
	}
	return cur.items[len(cur.items)-1]
}

func (n *node) get(key []byte) (Value, bool) {
	for {
		i, found := n.search(key)
		if found {
			return n.items[i].value, true
		}
		if n.leaf {
			return Value{}, false
		}
		n = n.children[i]
	}
}

func (n *node) insertNonFull(it item) {
	for {
		i, found := n.search(it.key)
		if found {
			n.items[i] = it
			return
		}
		if n.leaf {
			n.items = append(n.items, item{})
			copy(n.items[i+1:], n.items[i:])
			n.items[i] = it
			return
		}
		if len(n.children[i].items) == maxItems {
			n.split(i)
			switch bytes.Compare(it.key, n.items[i].key) {
			case 0:
				n.items[i] = it
				return
			case 1:
				i++
			}
		}
		n = n.children[i]
	}
}

// split moves the middle item of child i into n and turns the right half
// of the child into a new sibling.
func (n *node) split(i int) {
	child := n.children[i]
	mid := degree - 1
	middle := child.items[mid]
	right := &node{leaf: child.leaf}
	right.items = append(right.items, child.items[mid+1:]...)
	child.items = child.items[:mid:mid]
	if !child.leaf {
		right.children = append(right.children, child.children[mid+1:]...)
		child.children = child.children[: mid+1 : mid+1]
	}
	n.items = append(n.items, item{})
	copy(n.items[i+1:], n.items[i:])
	n.items[i] = middle
	n.children = append(n.children, nil)
	copy(n.children[i+2:], n.children[i+1:])
	n.children[i+1] = right
}

func (n *node) del(key []byte) bool {
	i, found := n.search(key)
	if found {
		if n.leaf {
			copy(n.items[i:], n.items[i+1:])
			n.items[len(n.items)-1] = item{}
			n.items = n.items[:len(n.items)-1]
			return true
		}
		pred := n.children[i].max()
		n.items[i] = pred
		if !n.children[i].del(pred.key) {
			return false
		}
		n.fixChild(i)
		return true
	}
	if n.leaf {
		return false
	}
	if !n.children[i].del(key) {
		return false
	}
	n.fixChild(i)
	return true
}

// fixChild restores the minimum occupancy of child i by borrowing from a
// sibling or merging two children.
func (n *node) fixChild(i int) {
	child := n.children[i]
	if len(child.items) >= degree-1 {
		return
	}
	if i > 0 && len(n.children[i-1].items) >= degree {
		left := n.children[i-1]
		child.items = append([]item{n.items[i-1]}, child.items...)
		n.items[i-1] = left.items[len(left.items)-1]
		left.items[len(left.items)-1] = item{}
		left.items = left.items[:len(left.items)-1]
		if !child.leaf {
			child.children = append([]*node{left.children[len(left.children)-1]}, child.children...)
			left.children[len(left.children)-1] = nil
			left.children = left.children[:len(left.children)-1]
		}
		return
	}
	if i < len(n.children)-1 && len(n.children[i+1].items) >= degree {
		right := n.children[i+1]
		child.items = append(child.items, n.items[i])
		n.items[i] = right.items[0]
		copy(right.items, right.items[1:])
		right.items[len(right.items)-1] = item{}
		right.items = right.items[:len(right.items)-1]
		if !child.leaf {
			child.children = append(child.children, right.children[0])
			copy(right.children, right.children[1:])
			right.children[len(right.children)-1] = nil
			right.children = right.children[:len(right.children)-1]
		}
		return
	}
	if i < len(n.children)-1 {
		n.merge(i)
		return
	}
	n.merge(i - 1)
}

func (n *node) merge(i int) {
	left, right := n.children[i], n.children[i+1]
	left.items = append(left.items, n.items[i])
	left.items = append(left.items, right.items...)
	left.children = append(left.children, right.children...)
	copy(n.items[i:], n.items[i+1:])
	n.items[len(n.items)-1] = item{}
	n.items = n.items[:len(n.items)-1]
	copy(n.children[i+1:], n.children[i+2:])
	n.children[len(n.children)-1] = nil
	n.children = n.children[:len(n.children)-1]
}

// walk visits every item in key order. Returning false stops the walk.
func (n *node) walk(fn func(item) bool) bool {
	for i := range n.items {
		if !n.leaf && !n.children[i].walk(fn) {
			return false
		}
		if !fn(n.items[i]) {
			return false
		}
	}
	if !n.leaf {
		return n.children[len(n.children)-1].walk(fn)
	}
	return true
}

// walkFrom visits items with keys >= from, in key order.
func (n *node) walkFrom(from []byte, fn func(item) bool) bool {
	i, _ := n.search(from)
	for ; i < len(n.items); i++ {
		if !n.leaf {
			if !n.children[i].walkFrom(from, fn) {
				return false
			}
			from = nil
		}
		if !fn(n.items[i]) {
			return false
		}
	}
	if !n.leaf {
		return n.children[len(n.children)-1].walkFrom(nil, fn)
	}
	return true
}
