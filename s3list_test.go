package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func outputKeys(t *testing.T, buf *bytes.Buffer) []string {
	t.Helper()
	var keys []string
	for line := range strings.Lines(buf.String()) {
		fields := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		if len(fields) != 4 {
			t.Fatalf("malformed line %q", line)
		}
		keys = append(keys, fields[0]+"/"+fields[1])
	}
	slices.Sort(keys)
	return keys
}

func expectedKeys(f *fakeS3) []string {
	var keys []string
	for _, e := range f.entries {
		keys = append(keys, e.key+"/"+e.versionID)
	}
	slices.Sort(keys)
	return keys
}

func listAll(t *testing.T, l *Listing, pageSize int32) []string {
	t.Helper()
	var buf bytes.Buffer
	out := NewOutput(&buf)
	for !l.Done {
		if err := l.NextPage(context.Background(), pageSize, out); err != nil {
			t.Fatal(err)
		}
	}
	out.Flush()
	return outputKeys(t, &buf)
}

func TestListingRange(t *testing.T) {
	for _, inclusive := range []bool{false, true} {
		f := newFakeS3("a", "b", "ba", "c", "d")
		f.inclusiveKeyMarker = inclusive
		// range is (b, c]
		got := listAll(t, NewListing(f, "bucket", "b", "c"), 1)
		want := []string{"ba/v1", "c/v1"}
		if !slices.Equal(got, want) {
			t.Errorf("inclusive=%v: got %q, want %q", inclusive, got, want)
		}
	}
}

func TestListingSplitCoversAll(t *testing.T) {
	for _, inclusive := range []bool{false, true} {
		f := newFakeS3("a", "b", "bO", "c", "d")
		f.entries = slices.Insert(f.entries, 3, fakeEntry{key: "bO", versionID: "v2", deleteMarker: true})
		f.inclusiveKeyMarker = inclusive
		var buf bytes.Buffer
		out := NewOutput(&buf)
		l := NewListing(f, "bucket", "", "")
		if err := l.NextPage(context.Background(), 2, out); err != nil {
			t.Fatal(err)
		}
		n, err := l.Split("bO") // split key equals an existing key
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range []*Listing{l, n} {
			for !x.Done {
				if err := x.NextPage(context.Background(), 2, out); err != nil {
					t.Fatal(err)
				}
			}
		}
		out.Flush()
		if got, want := outputKeys(t, &buf), expectedKeys(f); !slices.Equal(got, want) {
			t.Errorf("inclusive=%v: got %q, want %q", inclusive, got, want)
		}
	}
}

func TestListingSplitInvalid(t *testing.T) {
	f := newFakeS3()
	l := NewListing(f, "bucket", "b", "d")
	for _, k := range []string{"a", "b", "d", "e"} {
		if _, err := l.Split(k); !errors.Is(err, ErrInvalidSplit) {
			t.Errorf("Split(%q) error = %v, want ErrInvalidSplit", k, err)
		}
	}
}

func TestListingNilFields(t *testing.T) {
	// a response with all optional fields unset must not panic
	l := NewListing(nilClient{}, "bucket", "", "")
	if err := l.NextPage(context.Background(), 10, NewOutput(&bytes.Buffer{})); err != nil {
		t.Fatal(err)
	}
	if !l.Done {
		t.Error("expected listing to be done")
	}
}

func TestOutputFormat(t *testing.T) {
	var buf bytes.Buffer
	out := NewOutput(&buf)
	out.Write([]Entry{{"k", "v", 3, fakeTime}, {"d", "x", -1, fakeTime}})
	out.Flush()
	want := "k\tv\t3\t2026-01-02 03:04:05+00:00\nd\tx\t-1\t2026-01-02 03:04:05+00:00\n"
	if buf.String() != want {
		t.Errorf("got %q, want %q", buf.String(), want)
	}
	if n := out.Count(); n != 2 {
		t.Errorf("Count() = %d, want 2", n)
	}
}

func TestRun(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	alphabet := " !/09AZaz~"
	var keys []string
	for range 3000 {
		keys = append(keys, randomKey(r, alphabet, 6)+string(alphabet[r.IntN(len(alphabet))]))
	}
	// keys that coincide with initial boundaries
	keys = append(keys, InitialBoundaries(8)...)
	keys = append(keys, " ", "~", "~~~")
	for _, inclusive := range []bool{false, true} {
		for _, workers := range []int{1, 2, 3, 8, 100} {
			t.Run(fmt.Sprintf("inclusive=%v/workers=%d", inclusive, workers), func(t *testing.T) {
				f := newFakeS3(keys...)
				f.inclusiveKeyMarker = inclusive
				var buf bytes.Buffer
				out := NewOutput(&buf)
				if err := Run(context.Background(), f, "bucket", workers, out, nil); err != nil {
					t.Fatal(err)
				}
				out.Flush()
				if got, want := outputKeys(t, &buf), expectedKeys(f); !slices.Equal(got, want) {
					t.Errorf("got %d entries, want %d", len(got), len(want))
				}
			})
		}
	}
}

func TestRunEmptyBucket(t *testing.T) {
	var buf bytes.Buffer
	if err := Run(context.Background(), newFakeS3(), "bucket", 4, NewOutput(&buf), nil); err != nil {
		t.Fatal(err)
	}
}

func TestRunError(t *testing.T) {
	f := newFakeS3("a", "b")
	f.err = errors.New("boom")
	if err := Run(context.Background(), f, "bucket", 4, NewOutput(&bytes.Buffer{}), nil); !errors.Is(err, f.err) {
		t.Errorf("Run error = %v, want %v", err, f.err)
	}
}

// runSplits runs a listing and returns the number of splits that happened.
func runSplits(t *testing.T, f *fakeS3, workers int) int {
	t.Helper()
	var buf bytes.Buffer
	out := NewOutput(&buf)
	if err := Run(context.Background(), f, "bucket", workers, out, nil); err != nil {
		t.Fatal(err)
	}
	out.Flush()
	if got, want := outputKeys(t, &buf), expectedKeys(f); !slices.Equal(got, want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	return int(f.firstPages.Load()) - len(InitialBoundaries(workers)) - 1
}

func TestRunNoSplits(t *testing.T) {
	t.Run("single worker", func(t *testing.T) {
		// there is never an idle worker to hand work to
		if n := runSplits(t, newFakeS3(skewedKeys()...), 1); n != 0 {
			t.Errorf("got %d splits, want 0", n)
		}
	})
	t.Run("ranges fit in first page", func(t *testing.T) {
		// every initial range is finished by its first page, before any
		// split is considered
		var keys []string
		for c := minKeyChar; c <= maxKeyChar; c += 3 {
			keys = append(keys, string(c)+"x")
		}
		for range 20 {
			if n := runSplits(t, newFakeS3(keys...), 4); n != 0 {
				t.Fatalf("got %d splits, want 0", n)
			}
		}
	})
}

func TestRunSplitsSkewedBucket(t *testing.T) {
	// all keys fall into one initial range: idle workers must get work
	if n := runSplits(t, newFakeS3(skewedKeys()...), 4); n == 0 {
		t.Error("expected splits, got none")
	}
}

func skewedKeys() []string { return skewedKeysN(5000) }

// skewedKeysN returns n keys that all fall into a single initial range.
func skewedKeysN(n int) []string {
	var keys []string
	for i := range n {
		keys = append(keys, fmt.Sprintf("k%06d", i))
	}
	return keys
}

// errorCounter is a slog handler that counts error records.
type errorCounter struct{ n atomic.Int64 }

func (h *errorCounter) Enabled(context.Context, slog.Level) bool { return true }
func (h *errorCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.n.Add(1)
	}
	return nil
}
func (h *errorCounter) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *errorCounter) WithGroup(string) slog.Handler      { return h }

func TestRunStopsAfterError(t *testing.T) {
	const failAt = 20
	boom := errors.New("boom")
	keys := skewedKeysN(100000) // ~100 requests, so the failure hits mid-run
	defer slog.SetDefault(slog.Default())
	for range 20 {
		h := &errorCounter{}
		slog.SetDefault(slog.New(h))
		f := newFakeS3(keys...)
		f.hook = func(call int64) error {
			if call == failAt {
				return boom
			}
			return nil
		}
		err := Run(context.Background(), f, "bucket", 8, NewOutput(&bytes.Buffer{}), nil)
		if !errors.Is(err, boom) {
			t.Fatalf("Run error = %v, want %v", err, boom)
		}
		// follow-up failures caused by the cancellation must not be
		// reported as errors
		if n := h.n.Load(); n != 1 {
			t.Fatalf("%d errors logged, want 1", n)
		}
	}
}

func TestRunParentCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newFakeS3(skewedKeys()...)
	f.hook = func(call int64) error {
		if call == 10 {
			cancel()
		}
		return nil
	}
	if err := Run(ctx, f, "bucket", 4, NewOutput(&bytes.Buffer{}), nil); !errors.Is(err, context.Canceled) {
		t.Errorf("Run error = %v, want context.Canceled", err)
	}
}
