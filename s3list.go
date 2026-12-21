package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ListObjectVersionsAPI is the subset of the S3 client used by Listing.
type ListObjectVersionsAPI interface {
	ListObjectVersions(ctx context.Context, params *s3.ListObjectVersionsInput, optFns ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error)
}

var ErrInvalidSplit = errors.New("invalid split key")

// Listing lists all object versions and delete markers with keys in the
// half-open range (MinKey, MaxKey]. An empty MinKey means "from the start",
// an empty MaxKey means "to the end".
type Listing struct {
	client          ListObjectVersionsAPI
	Bucket          string
	keyMarker       *string
	versionIDMarker *string
	Count           int
	Done            bool
	MinKey          string
	MaxKey          string
	// throttles, if not nil, records throttled attempts of this listing.
	throttles *ThrottleRegistry
}

func NewListing(client ListObjectVersionsAPI, bucket, minKey, maxKey string) *Listing {
	l := &Listing{
		client: client,
		Bucket: bucket,
		MinKey: minKey,
		MaxKey: maxKey,
	}
	if minKey != "" {
		l.keyMarker = &minKey
	}
	return l
}

// position returns the key up to which the listing has progressed.
func (l *Listing) position() string {
	if l.keyMarker != nil {
		return *l.keyMarker
	}
	return l.MinKey
}

func (l *Listing) inRange(key string) bool {
	return key > l.MinKey
}

func (l *Listing) beyondMax(key string) bool {
	return l.MaxKey != "" && key > l.MaxKey
}

// SplitKey returns a key between the current position and MaxKey, or "" if
// the remaining range cannot be split.
func (l *Listing) SplitKey() (string, error) {
	return SplitKey(l.position(), l.MaxKey)
}

// Split shrinks l to (MinKey, key] and returns a new listing for the
// remaining range (key, MaxKey].
func (l *Listing) Split(key string) (*Listing, error) {
	if key <= l.position() || (l.MaxKey != "" && key >= l.MaxKey) {
		return nil, fmt.Errorf("%w: %q not in (%q, %q)", ErrInvalidSplit, key, l.position(), l.MaxKey)
	}
	n := NewListing(l.client, l.Bucket, key, l.MaxKey)
	n.throttles = l.throttles
	l.MaxKey = key
	return n, nil
}

// NextPage fetches the next page and writes all entries in range to out.
func (l *Listing) NextPage(ctx context.Context, maxKeys int32, out *Output) error {
	if l.Done {
		return nil
	}
	if l.throttles != nil {
		ctx = withThrottleRecorder(ctx, func() { l.throttles.record(l) })
	}
	resp, err := l.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket:          &l.Bucket,
		KeyMarker:       l.keyMarker,
		VersionIdMarker: l.versionIDMarker,
		MaxKeys:         &maxKeys,
	})
	if err != nil {
		return err
	}
	var entries []Entry
	for _, v := range resp.Versions {
		key := aws.ToString(v.Key)
		if l.beyondMax(key) {
			l.Done = true
			break
		}
		if l.inRange(key) {
			entries = append(entries, Entry{key, aws.ToString(v.VersionId), aws.ToInt64(v.Size), aws.ToTime(v.LastModified)})
		}
	}
	for _, d := range resp.DeleteMarkers {
		key := aws.ToString(d.Key)
		if l.beyondMax(key) {
			l.Done = true
			break
		}
		if l.inRange(key) {
			entries = append(entries, Entry{key, aws.ToString(d.VersionId), -1, aws.ToTime(d.LastModified)})
		}
	}
	if err := out.Write(entries); err != nil {
		return err
	}
	l.Count += len(entries)
	if !aws.ToBool(resp.IsTruncated) {
		l.Done = true
	}
	if !l.Done {
		if resp.NextKeyMarker == nil {
			return errors.New("truncated response without NextKeyMarker")
		}
		l.keyMarker = resp.NextKeyMarker
		l.versionIDMarker = resp.NextVersionIdMarker
	}
	return nil
}
