package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

var retryModes = []string{retryModeAdaptive, retryModeStandard}

func noBackoff(so *retry.StandardOptions) {
	so.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
}

// fakeStatusClient returns an S3 client whose n-th attempt (1-based) is
// answered with the status and S3 error code returned by respond; an empty
// code means success.
func fakeStatusClient(t *testing.T, mode string, maxRetries int, respond func(n int) (int, string)) (*s3.Client, *RetryStats) {
	t.Helper()
	stats := &RetryStats{}
	r, err := newRetryer(mode, maxRetries, stats, noBackoff)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	client := s3.New(s3.Options{
		Region:      "eu-west-1",
		Credentials: aws.AnonymousCredentials{},
		Retryer:     r,
		HTTPClient: httpFunc(func(req *http.Request) (*http.Response, error) {
			n++
			status, code := respond(n)
			body := `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`
			if code != "" {
				body = `<Error><Code>` + code + `</Code><Message>m</Message></Error>`
			}
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
		}),
	}, WithFastListObjectVersions)
	return client, stats
}

func listOnce(client *s3.Client) error {
	_, err := client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{Bucket: aws.String("bucket")})
	return err
}

func checkStats(t *testing.T, s *RetryStats, attempts, throttled, retries int64) {
	t.Helper()
	if a, th, r := s.Attempts.Load(), s.Throttled.Load(), s.Retries.Load(); a != attempts || th != throttled || r != retries {
		t.Errorf("attempts/throttled/retries = %d/%d/%d, want %d/%d/%d", a, th, r, attempts, throttled, retries)
	}
}

func TestRetryerThrottling(t *testing.T) {
	for _, mode := range retryModes {
		t.Run(mode, func(t *testing.T) {
			// throttled twice, then successful
			client, stats := fakeStatusClient(t, mode, 10, func(n int) (int, string) {
				if n <= 2 {
					return 503, "SlowDown"
				}
				return 200, ""
			})
			if err := listOnce(client); err != nil {
				t.Fatalf("expected success after retries: %v", err)
			}
			checkStats(t, stats, 3, 2, 2)
		})
	}
}

func TestRetryerGivesUp(t *testing.T) {
	// throttled on every attempt: the last throttled attempt is counted,
	// but not retried
	client, stats := fakeStatusClient(t, retryModeStandard, 2, func(int) (int, string) { return 503, "SlowDown" })
	err := listOnce(client)
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "SlowDown" {
		t.Errorf("error = %v, want SlowDown", err)
	}
	checkStats(t, stats, 3, 3, 2)
}

func TestRetryerNonThrottleError(t *testing.T) {
	// a retryable error that is not throttling counts as retry only
	client, stats := fakeStatusClient(t, retryModeStandard, 10, func(n int) (int, string) {
		if n == 1 {
			return 500, "InternalError"
		}
		return 200, ""
	})
	if err := listOnce(client); err != nil {
		t.Fatal(err)
	}
	checkStats(t, stats, 2, 0, 1)
}

func TestRetryerMaxAttempts(t *testing.T) {
	for _, mode := range retryModes {
		for _, retries := range []int{0, 3, 10} {
			r, err := newRetryer(mode, retries, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := r.MaxAttempts(); got != retries+1 {
				t.Errorf("%s: MaxAttempts() = %d, want %d", mode, got, retries+1)
			}
		}
	}
}

func TestRetryerUnknownMode(t *testing.T) {
	if _, err := newRetryer("fast", 3, nil); err == nil {
		t.Error("expected error for unknown retry mode")
	}
}

func TestRetryerNoRetryQuota(t *testing.T) {
	// Under sustained throttling the SDK's default retry quota would be
	// exhausted, failing requests without retrying them.
	throttled := &smithy.GenericAPIError{Code: "SlowDown"}
	exhausted := func(r aws.Retryer) bool {
		for range 1000 {
			if _, err := r.GetRetryToken(context.Background(), throttled); err != nil {
				return true
			}
		}
		return false
	}
	if !exhausted(retry.NewStandard()) {
		t.Error("SDK default: expected the retry quota to be exhausted")
	}
	for _, mode := range retryModes {
		r, err := newRetryer(mode, 10, &RetryStats{})
		if err != nil {
			t.Fatal(err)
		}
		if exhausted(r) {
			t.Errorf("%s: retry quota exhausted", mode)
		}
	}
}
