// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

// Match reports whether key matches a glob pattern. Supported syntax:
// '*' any run of bytes, '?' one byte, '[abc]' and '[a-z]' classes with an
// optional leading '^' negation, and '\' escaping the next byte.
func Match(pattern, key []byte) bool {
	pi, si := 0, 0
	starP, starS := -1, 0
	for si < len(key) {
		if pi < len(pattern) {
			switch pattern[pi] {
			case '*':
				starP, starS = pi, si
				pi++
				continue
			case '?':
				pi++
				si++
				continue
			case '[':
				ok, n := matchClass(pattern[pi:], key[si])
				if ok {
					pi += n
					si++
					continue
				}
			case '\\':
				if pi+1 < len(pattern) && pattern[pi+1] == key[si] {
					pi += 2
					si++
					continue
				}
			default:
				if pattern[pi] == key[si] {
					pi++
					si++
					continue
				}
			}
		}
		if starP < 0 {
			return false
		}
		starS++
		si = starS
		pi = starP + 1
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

// matchClass matches one byte against a class that starts at pattern[0]=='['.
// It returns whether the byte matched and the class length including both
// brackets.
func matchClass(pattern []byte, c byte) (bool, int) {
	i := 1
	negate := false
	if i < len(pattern) && pattern[i] == '^' {
		negate = true
		i++
	}
	matched := false
	first := true
	for i < len(pattern) && (first || pattern[i] != ']') {
		first = false
		if pattern[i] == '\\' && i+1 < len(pattern) {
			i++
		}
		lo := pattern[i]
		hi := lo
		if i+2 < len(pattern) && pattern[i+1] == '-' && pattern[i+2] != ']' {
			if pattern[i+2] == '\\' && i+3 < len(pattern) {
				hi = pattern[i+3]
				i += 4
			} else {
				hi = pattern[i+2]
				i += 3
			}
		} else {
			i++
		}
		if c >= lo && c <= hi {
			matched = true
		}
	}
	if i >= len(pattern) {
		return false, len(pattern)
	}
	return matched != negate, i + 1
}
