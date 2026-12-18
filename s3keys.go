package main

import (
	"errors"
	"fmt"
)

// Keys are assumed to consist of printable ASCII characters only.
const (
	minKeyChar byte = 0x20 // ' '
	maxKeyChar byte = 0x7e // '~'
)

var ErrInvalidKey = errors.New("key contains characters outside printable ASCII")

func validKey(key string) error {
	for i := 0; i < len(key); i++ {
		if key[i] < minKeyChar || key[i] > maxKeyChar {
			return fmt.Errorf("%w: %q", ErrInvalidKey, key)
		}
	}
	return nil
}

// SplitKey returns a key k with lo < k < hi, roughly in the middle of the
// interval. An empty hi means the interval is unbounded above. If no such key
// exists, SplitKey returns "".
func SplitKey(lo, hi string) (string, error) {
	if err := validKey(lo); err != nil {
		return "", err
	}
	if err := validKey(hi); err != nil {
		return "", err
	}
	hiInf := hi == ""
	if !hiInf && lo >= hi {
		return "", nil
	}
	prefix := make([]byte, 0, len(lo)+1)
	for i := 0; ; i++ {
		a := int(minKeyChar) - 1 // lower exclusive bound for the next char
		if i < len(lo) {
			a = int(lo[i])
		}
		b := int(maxKeyChar) + 1 // upper exclusive bound for the next char
		if !hiInf {
			if i >= len(hi) {
				// prefix == hi, nothing in between
				return "", nil
			}
			b = int(hi[i])
		}
		if b-a >= 2 {
			return string(append(prefix, byte((a+b)/2))), nil
		}
		switch {
		case a == b:
			prefix = append(prefix, byte(a))
		case a < int(minKeyChar):
			// lo is exhausted and hi[i] == minKeyChar: prefix+hi[i] is
			// > lo, and < hi unless it equals hi
			if i+1 < len(hi) {
				return string(append(prefix, byte(b))), nil
			}
			return "", nil
		default:
			// b == a+1: anything starting with prefix+a is < hi
			prefix = append(prefix, byte(a))
			hiInf = true
		}
	}
}

// InitialBoundaries divides the key space into n ranges and returns the n-1
// inner boundaries in ascending order (duplicates removed).
func InitialBoundaries(n int) []string {
	var bounds []string
	numChars := int(maxKeyChar-minKeyChar) + 1
	for i := 1; i < n; i++ {
		b := string(rune(int(minKeyChar) + i*numChars/n))
		if len(bounds) == 0 || bounds[len(bounds)-1] != b {
			bounds = append(bounds, b)
		}
	}
	return bounds
}
