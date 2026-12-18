package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeEntry struct {
	key, versionID string
	deleteMarker   bool
}

// fakeS3 emulates ListObjectVersions pagination on an in-memory bucket.
type fakeS3 struct {
	entries []fakeEntry // sorted by key, versions in insertion order
	// Real S3 treats KeyMarker (without VersionIdMarker) as exclusive.
	// inclusiveKeyMarker makes it inclusive to exercise the safeguard filter
	// in Listing.
	inclusiveKeyMarker bool
	err                error
	// hook, if set, is called with the 1-based number of each request; a
	// non-nil result is returned as the request's error.
	hook  func(call int64) error
	calls atomic.Int64
	// firstPages counts requests without VersionIdMarker, i.e. the first
	// page of each listing.
	firstPages atomic.Int64
}

func newFakeS3(keys ...string) *fakeS3 {
	f := &fakeS3{}
	seen := map[string]int{}
	for _, k := range keys {
		seen[k]++
		f.entries = append(f.entries, fakeEntry{key: k, versionID: fmt.Sprintf("v%d", seen[k])})
	}
	sort.SliceStable(f.entries, func(i, j int) bool { return f.entries[i].key < f.entries[j].key })
	return f
}

var fakeTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func (f *fakeS3) ListObjectVersions(ctx context.Context, in *s3.ListObjectVersionsInput, _ ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	call := f.calls.Add(1)
	if in.VersionIdMarker == nil {
		f.firstPages.Add(1)
	}
	if f.err != nil {
		return nil, f.err
	}
	if f.hook != nil {
		if err := f.hook(call); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := 0
	if in.KeyMarker != nil {
		km := *in.KeyMarker
		if in.VersionIdMarker != nil {
			for start < len(f.entries) && !(f.entries[start].key == km && f.entries[start].versionID == *in.VersionIdMarker) {
				start++
			}
			start++
		} else {
			for start < len(f.entries) && (f.entries[start].key < km || (!f.inclusiveKeyMarker && f.entries[start].key == km)) {
				start++
			}
		}
	}
	maxKeys := int(aws.ToInt32(in.MaxKeys))
	if maxKeys == 0 {
		maxKeys = 1000
	}
	end := min(start+maxKeys, len(f.entries))
	out := &s3.ListObjectVersionsOutput{IsTruncated: aws.Bool(end < len(f.entries))}
	for _, e := range f.entries[start:end] {
		if e.deleteMarker {
			out.DeleteMarkers = append(out.DeleteMarkers, types.DeleteMarkerEntry{
				Key: aws.String(e.key), VersionId: aws.String(e.versionID), LastModified: aws.Time(fakeTime),
			})
		} else {
			out.Versions = append(out.Versions, types.ObjectVersion{
				Key: aws.String(e.key), VersionId: aws.String(e.versionID), Size: aws.Int64(int64(len(e.key))), LastModified: aws.Time(fakeTime),
			})
		}
	}
	if end < len(f.entries) && end > start {
		last := f.entries[end-1]
		out.NextKeyMarker = aws.String(last.key)
		out.NextVersionIdMarker = aws.String(last.versionID)
	}
	return out, nil
}

// nilClient returns a response with all optional fields unset.
type nilClient struct{}

func (nilClient) ListObjectVersions(context.Context, *s3.ListObjectVersionsInput, ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	return &s3.ListObjectVersionsOutput{Versions: []types.ObjectVersion{{}}, DeleteMarkers: []types.DeleteMarkerEntry{{}}}, nil
}

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}
