package main

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
)

const (
	retryModeAdaptive = "adaptive"
	retryModeStandard = "standard"
)

// RetryStats counts request attempts across all requests of a client.
type RetryStats struct {
	Attempts  atomic.Int64 // all attempts, including retries
	Throttled atomic.Int64 // attempts that failed because S3 throttled (e.g. 503 SlowDown)
	Retries   atomic.Int64 // attempts that were retried, for any reason
}

// newRetryer returns the retryer for the S3 client.
//
//   - adaptive: the SDK's adaptive mode, which additionally limits the
//     client's overall request rate and reduces it on every throttling error
//   - standard: exponential backoff with jitter per request only
//
// In both modes the SDK's retry quota is disabled: under sustained
// throttling it would be exhausted and make requests fail without retrying.
// Attempts are counted in stats, if not nil.
func newRetryer(mode string, maxRetries int, stats *RetryStats, optFns ...func(*retry.StandardOptions)) (aws.RetryerV2, error) {
	stdOpts := func(so *retry.StandardOptions) {
		so.MaxAttempts = maxRetries + 1
		so.RateLimiter = ratelimit.None
		for _, fn := range optFns {
			fn(so)
		}
	}
	var r aws.RetryerV2
	switch mode {
	case retryModeAdaptive:
		r = retry.NewAdaptiveMode(func(o *retry.AdaptiveModeOptions) {
			o.StandardOptions = append(o.StandardOptions, stdOpts)
		})
	case retryModeStandard:
		r = retry.NewStandard(stdOpts)
	default:
		return nil, fmt.Errorf("unknown retry mode %q", mode)
	}
	if stats == nil {
		return r, nil
	}
	return &countingRetryer{RetryerV2: r, stats: stats}, nil
}

// countingRetryer counts attempts, throttled attempts and retries without
// changing the behavior of the wrapped retryer.
type countingRetryer struct {
	aws.RetryerV2
	stats *RetryStats
}

var isThrottle = retry.IsErrorThrottles(retry.DefaultThrottles)

func (r *countingRetryer) count(err error) {
	r.stats.Attempts.Add(1)
	if err != nil && isThrottle.IsErrorThrottle(err) == aws.TrueTernary {
		r.stats.Throttled.Add(1)
	}
}

func (r *countingRetryer) GetAttemptToken(ctx context.Context) (func(error) error, error) {
	release, err := r.RetryerV2.GetAttemptToken(ctx)
	if err != nil {
		return nil, err
	}
	return func(err error) error {
		r.count(err)
		return release(err)
	}, nil
}

// GetInitialToken is only used by SDK versions that do not support
// RetryerV2; it is wrapped for completeness.
func (r *countingRetryer) GetInitialToken() func(error) error {
	release := r.RetryerV2.GetInitialToken()
	return func(err error) error {
		r.count(err)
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
