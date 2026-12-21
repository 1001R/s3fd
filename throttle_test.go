package main

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestRetryerRecordsThrottle(t *testing.T) {
	var recorded atomic.Int64
	ctx := withThrottleRecorder(context.Background(), func() { recorded.Add(1) })
	client, _ := fakeStatusClient(10, func(n int) (int, string) {
		switch n {
		case 1, 2:
			return 503, "SlowDown"
		case 3:
			return 500, "InternalError" // retried, but not throttling
		}
		return 200, ""
	})
	if _, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String("bucket")}); err != nil {
		t.Fatal(err)
	}
	if n := recorded.Load(); n != 2 {
		t.Errorf("recorded %d throttles, want 2", n)
	}
}

func TestThrottleRegistryTake(t *testing.T) {
	r := NewThrottleRegistry()
	a := NewListing(nil, "bucket", "a", "b")
	c := NewListing(nil, "bucket", "c", "")
	r.record(a)
	r.record(c)
	r.record(c)
	got := r.Take()
	want := []ThrottledRange{
		{MinKey: "c", Position: "c", MaxKey: "", Count: 2},
		{MinKey: "a", Position: "a", MaxKey: "b", Count: 1},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Take() = %+v, want %+v", got, want)
	}
	if got := r.Take(); len(got) != 0 {
		t.Errorf("Take() after reset = %+v, want empty", got)
	}
}

// hotRangeS3 reports every request whose key marker starts with hot as
// throttled, the way the retryer would for a throttled attempt.
type hotRangeS3 struct {
	*fakeS3
	hot      string
	recorded atomic.Int64
}

func (h *hotRangeS3) ListObjectVersions(ctx context.Context, in *s3.ListObjectVersionsInput, optFns ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	if strings.HasPrefix(aws.ToString(in.KeyMarker), h.hot) {
		h.recorded.Add(1)
		recordThrottle(ctx)
	}
	return h.fakeS3.ListObjectVersions(ctx, in, optFns...)
}

func TestRunAttributesThrottles(t *testing.T) {
	var keys []string
	for _, team := range []string{"a1", "k7", "z3"} {
		for i := range 3000 {
			keys = append(keys, fmt.Sprintf("%s/%06d", team, i))
		}
	}
	f := &hotRangeS3{fakeS3: newFakeS3(keys...), hot: "k7/"}
	throttles := NewThrottleRegistry()
	if err := Run(context.Background(), f, "bucket", 8, NewOutput(&bytes.Buffer{}), throttles); err != nil {
		t.Fatal(err)
	}
	ranges := throttles.Take()
	if len(ranges) == 0 {
		t.Fatal("no throttled ranges recorded")
	}
	var total int64
	for _, r := range ranges {
		total += r.Count
		if !strings.HasPrefix(r.Position, "k7/") {
			t.Errorf("throttle attributed to %+v, outside the hot range", r)
		}
	}
	if total != f.recorded.Load() {
		t.Errorf("recorded %d throttles in ranges, want %d", total, f.recorded.Load())
	}
}
