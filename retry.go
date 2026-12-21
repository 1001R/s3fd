package main

import (
	"context"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
)

// RetryStats counts request attempts across all requests of a client.
type RetryStats struct {
	Attempts  atomic.Int64 // all attempts, including retries
	Throttled atomic.Int64 // attempts that failed because S3 throttled (e.g. 503 SlowDown)
	Retries   atomic.Int64 // attempts that were retried, for any reason
}

// newRetryer returns the retryer for the S3 client: exponential backoff with
// jitter per request, without limiting the client's overall request rate. The
// SDK's retry quota is disabled: under sustained
// throttling it would be exhausted and make requests fail without retrying.
// Attempts are counted in stats, if not nil.
func newRetryer(maxRetries int, stats *RetryStats, optFns ...func(*retry.StandardOptions)) aws.RetryerV2 {
	var r aws.RetryerV2 = retry.NewStandard(func(so *retry.StandardOptions) {
		so.MaxAttempts = maxRetries + 1
		so.RateLimiter = ratelimit.None
		for _, fn := range optFns {
			fn(so)
		}
	})
	if stats == nil {
		return r
	}
	return &countingRetryer{RetryerV2: r, stats: stats}
}

// countingRetryer counts attempts, throttled attempts and retries without
// changing the behavior of the wrapped retryer.
type countingRetryer struct {
	aws.RetryerV2
	stats *RetryStats
}

var isThrottle = retry.IsErrorThrottles(retry.DefaultThrottles)

func (r *countingRetryer) count(ctx context.Context, err error) {
	r.stats.Attempts.Add(1)
	if err != nil && isThrottle.IsErrorThrottle(err) == aws.TrueTernary {
		r.stats.Throttled.Add(1)
		recordThrottle(ctx)
	}
}

func (r *countingRetryer) GetAttemptToken(ctx context.Context) (func(error) error, error) {
	release, err := r.RetryerV2.GetAttemptToken(ctx)
	if err != nil {
		return nil, err
	}
	return func(err error) error {
		r.count(ctx, err)
		return release(err)
	}, nil
}

// GetInitialToken is only used if the SDK does not detect RetryerV2; it is
// wrapped for completeness.
func (r *countingRetryer) GetInitialToken() func(error) error {
	release := r.RetryerV2.GetInitialToken()
	return func(err error) error {
		r.count(context.Background(), err)
		return release(err)
	}
}

func (r *countingRetryer) GetRetryToken(ctx context.Context, opErr error) (func(error) error, error) {
	release, err := r.RetryerV2.GetRetryToken(ctx, opErr)
	if err == nil {
		r.stats.Retries.Add(1)
	}
	return release, err
}
