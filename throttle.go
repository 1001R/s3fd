package main

import (
	"cmp"
	"context"
	"slices"
	"sync"
)

// Throttled attempts are attributed to the key range of the listing that
// sent them: Listing.NextPage attaches a callback to the request context,
// which the retryer calls for each throttled attempt.

type throttleRecorderKey struct{}

func withThrottleRecorder(ctx context.Context, record func()) context.Context {
	return context.WithValue(ctx, throttleRecorderKey{}, record)
}

// recordThrottle calls the throttle recorder of ctx, if any.
func recordThrottle(ctx context.Context) {
	if record, ok := ctx.Value(throttleRecorderKey{}).(func()); ok {
		record()
	}
}

// ThrottledRange describes a listing that was throttled.
type ThrottledRange struct {
	MinKey   string // start of the listing's range (exclusive)
	Position string // the listing's position when last throttled
	MaxKey   string // end of the listing's range when last throttled
	Count    int64  // throttled attempts
}

// ThrottleRegistry collects throttled attempts per listing.
type ThrottleRegistry struct {
	mu     sync.Mutex
	ranges map[*Listing]*ThrottledRange
}

func NewThrottleRegistry() *ThrottleRegistry {
	return &ThrottleRegistry{ranges: map[*Listing]*ThrottledRange{}}
}

// record must be called from the goroutine that owns l.
func (r *ThrottleRegistry) record(l *Listing) {
	pos, maxKey := l.position(), l.MaxKey
	r.mu.Lock()
	defer r.mu.Unlock()
	tr := r.ranges[l]
	if tr == nil {
		tr = &ThrottledRange{MinKey: l.MinKey}
		r.ranges[l] = tr
	}
	tr.Position, tr.MaxKey = pos, maxKey
	tr.Count++
}

// Take returns the ranges throttled since the last call, most throttled
// first, and resets the registry.
func (r *ThrottleRegistry) Take() []ThrottledRange {
	r.mu.Lock()
	ranges := r.ranges
	r.ranges = map[*Listing]*ThrottledRange{}
	r.mu.Unlock()
	res := make([]ThrottledRange, 0, len(ranges))
	for _, tr := range ranges {
		res = append(res, *tr)
	}
	slices.SortFunc(res, func(a, b ThrottledRange) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.MinKey, b.MinKey))
	})
	return res
}
