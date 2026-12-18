package main

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
)

func TestSplitKey(t *testing.T) {
	tests := []struct{ lo, hi, want string }{
		{"a", "e", "c"},
		{"xxxa", "xxxe", "xxxc"},
		{"", "foo", "B"},
		{"bi", "c", "bt"},
		{"a", "", "p"},
		{"", "", "O"},
		// regressions: result used to be <= lo or >= hi
		{"a~~", "b", "a~~O"},
		{"a~", "b", "a~O"},
		{"a", "a!", "a "},
		{"", "  ", " "},
		// no key exists in between
		{"a", "a ", ""},
		{"a", "a", ""},
		{"b", "a", ""},
	}
	for _, tt := range tests {
		got, err := SplitKey(tt.lo, tt.hi)
		if err != nil || got != tt.want {
			t.Errorf("SplitKey(%q, %q) = %q, %v; want %q", tt.lo, tt.hi, got, err, tt.want)
		}
	}
}

func TestSplitKeyInvalid(t *testing.T) {
	for _, k := range []string{"a\tb", "\x7f", "ä"} {
		if _, err := SplitKey(k, ""); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("SplitKey(%q) error = %v, want ErrInvalidKey", k, err)
		}
	}
}

func checkSplitKey(t *testing.T, lo, hi string) {
	t.Helper()
	got, err := SplitKey(lo, hi)
	if err != nil {
		t.Fatalf("SplitKey(%q, %q): %v", lo, hi, err)
	}
	// the only intervals without any key in between
	empty := (hi != "" && lo >= hi) || hi == lo+" "
	if got == "" {
		if !empty {
			t.Errorf("SplitKey(%q, %q) = \"\" although a split key exists", lo, hi)
		}
		return
	}
	if empty || got <= lo || (hi != "" && got >= hi) {
		t.Errorf("SplitKey(%q, %q) = %q, not strictly in between", lo, hi, got)
	}
}

func randomKey(r *rand.Rand, alphabet string, maxLen int) string {
	b := make([]byte, r.IntN(maxLen+1))
	for i := range b {
		b[i] = alphabet[r.IntN(len(alphabet))]
	}
	return string(b)
}

func TestSplitKeyRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	// a small alphabet including the edge characters provokes common
	// prefixes and adjacent characters
	alphabet := " !ab~}"
	for range 100000 {
		lo, hi := randomKey(r, alphabet, 5), randomKey(r, alphabet, 5)
		checkSplitKey(t, lo, hi)
		checkSplitKey(t, lo, lo+" ")
	}
}

func FuzzSplitKey(f *testing.F) {
	f.Add("a~~", "b")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, lo, hi string) {
		if validKey(lo) != nil || validKey(hi) != nil {
			t.Skip()
		}
		checkSplitKey(t, lo, hi)
	})
}

func TestInitialBoundaries(t *testing.T) {
	for _, n := range []int{1, 2, 4, 95, 96, 1000} {
		b := InitialBoundaries(n)
		if len(b) > n-1 || len(b) > 95 {
			t.Errorf("n=%d: %d boundaries", n, len(b))
		}
		for i := 1; i < len(b); i++ {
			if b[i-1] >= b[i] {
				t.Errorf("n=%d: boundaries not strictly ascending: %q", n, b)
			}
		}
	}
	if got := strings.Join(InitialBoundaries(4), ","); got != "7,O,g" {
		t.Errorf("InitialBoundaries(4) = %q", got)
	}
}
