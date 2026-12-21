package main

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
)

const (
	firstPageSize int32 = 10 // small first page so that splitting can start early
	pageSize      int32 = 1000
)

type scheduler struct {
	client   ListObjectVersionsAPI
	bucket   string
	out      *Output
	listings chan *Listing
	// idle holds tokens for idle workers. A busy worker that can take a token
	// splits its listing and queues the upper half. Tokens are not bound to a
	// specific worker: idle tokens + queued listings + active listings ==
	// numWorkers at all times, so the number of tokens equals the number of
	// idle workers not already covered by a queued listing.
	idle    chan struct{}
	pending sync.WaitGroup
	cancel  context.CancelFunc
	errOnce sync.Once
	err     error
	// aborted is set when a listing is skipped or stopped because the run was
	// cancelled, i.e. the output is incomplete.
	aborted atomic.Bool
}

// Run lists all object versions of bucket using numWorkers concurrent workers
// and writes them to out. If throttles is not nil, throttled attempts are
// recorded there per listing. It returns the first error encountered, or the
// parent context's error if the run was cancelled before completion.
func Run(parent context.Context, client ListObjectVersionsAPI, bucket string, numWorkers int, out *Output, throttles *ThrottleRegistry) error {
	if numWorkers < 1 {
		numWorkers = 1
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// Both channels have capacity numWorkers, so by the invariant above no
	// send on them can block.
	s := &scheduler{
		client:   client,
		bucket:   bucket,
		out:      out,
		listings: make(chan *Listing, numWorkers),
		idle:     make(chan struct{}, numWorkers),
		cancel:   cancel,
	}
	minKey := ""
	bounds := InitialBoundaries(numWorkers)
	for _, maxKey := range append(bounds, "") {
		s.pending.Add(1)
		l := NewListing(client, bucket, minKey, maxKey)
		l.throttles = throttles
		s.listings <- l
		minKey = maxKey
	}
	// With more than 95 workers there are fewer initial ranges than workers
	// (InitialBoundaries deduplicates); the surplus workers start idle.
	for range numWorkers - len(bounds) - 1 {
		s.idle <- struct{}{}
	}
	var workers sync.WaitGroup
	for i := range numWorkers {
		workers.Go(func() { s.worker(ctx, i) })
	}
	s.pending.Wait()
	close(s.listings)
	workers.Wait()
	if s.err == nil && s.aborted.Load() {
		return parent.Err()
	}
	return s.err
}

func (s *scheduler) fail(err error) {
	s.errOnce.Do(func() {
		s.err = err
		s.cancel()
	})
}

func (s *scheduler) worker(ctx context.Context, id int) {
	for l := range s.listings {
		// After cancellation, queued listings are skipped but must still be
		// accounted for so that Run terminates.
		if ctx.Err() != nil {
			s.aborted.Store(true)
		} else {
			s.process(ctx, id, l)
		}
		s.pending.Done()
		s.idle <- struct{}{}
	}
	slog.Debug("worker terminated", "worker", id)
}

func (s *scheduler) process(ctx context.Context, id int, l *Listing) {
	logger := slog.Default().With("worker", id, "minKey", l.MinKey)
	logger.Debug("start", "maxKey", l.MaxKey)
	maxKeys := firstPageSize
	for {
		if ctx.Err() != nil {
			s.aborted.Store(true)
			logger.Debug("cancelled")
			return
		}
		if err := l.NextPage(ctx, maxKeys, s.out); err != nil {
			if ctx.Err() != nil {
				// consequence of the cancellation, not a new error
				s.aborted.Store(true)
				logger.Debug("cancelled", "error", err)
				return
			}
			logger.Error("listing failed", "error", err)
			s.fail(err)
			return
		}
		if l.Done {
			break
		}
		maxKeys = pageSize
		select {
		case <-s.idle:
		default:
			continue
		}
		if ctx.Err() != nil {
			s.idle <- struct{}{}
			continue // handled at the top of the loop
		}
		splitKey, err := l.SplitKey()
		if err == nil && splitKey != "" {
			var n *Listing
			if n, err = l.Split(splitKey); err == nil {
				logger.Debug("split", "splitKey", splitKey)
				s.pending.Add(1)
				s.listings <- n
				continue
			}
		}
		// return the token so another worker may split instead
		s.idle <- struct{}{}
		if err != nil {
			logger.Error("split failed", "error", err)
			s.fail(err)
			return
		}
		logger.Debug("cannot split")
	}
	logger.Debug("done", "maxKey", l.MaxKey, "count", l.Count)
}
