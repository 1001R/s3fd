package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type httpFunc func(*http.Request) (*http.Response, error)

func (f httpFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

// newTestClient returns an S3 client that answers every request with the
// given status and body, without network access.
func newTestClient(status int, body string, fast bool) *s3.Client {
	opts := s3.Options{
		Region:           "eu-west-1",
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
		HTTPClient: httpFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:    status,
				Header:        http.Header{"Content-Type": {"application/xml"}},
				Body:          io.NopCloser(strings.NewReader(body)),
				ContentLength: int64(len(body)),
				Request:       r,
			}, nil
		}),
	}
	var fns []func(*s3.Options)
	if fast {
		fns = append(fns, WithFastListObjectVersions)
	}
	return s3.New(opts, fns...)
}

func listVersions(status int, body string, fast bool) (*s3.ListObjectVersionsOutput, error) {
	return newTestClient(status, body, fast).ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{
		Bucket: aws.String("bucket"),
	})
}

type entrySummary struct {
	Key, VersionID, LastModified string
	Size                         *int64
	IsLatest                     *bool
}

type outputSummary struct {
	IsTruncated                        *bool
	NextKeyMarker, NextVersionIDMarker *string
	Versions, DeleteMarkers            []entrySummary
}

func fmtTime(t *time.Time) string {
	if t == nil {
		return "<nil>"
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// summarize projects an output to the fields populated by the fast parser.
func summarize(out *s3.ListObjectVersionsOutput) outputSummary {
	s := outputSummary{
		IsTruncated:         out.IsTruncated,
		NextKeyMarker:       out.NextKeyMarker,
		NextVersionIDMarker: out.NextVersionIdMarker,
	}
	for _, v := range out.Versions {
		s.Versions = append(s.Versions, entrySummary{aws.ToString(v.Key), aws.ToString(v.VersionId), fmtTime(v.LastModified), v.Size, v.IsLatest})
	}
	for _, d := range out.DeleteMarkers {
		s.DeleteMarkers = append(s.DeleteMarkers, entrySummary{aws.ToString(d.Key), aws.ToString(d.VersionId), fmtTime(d.LastModified), nil, d.IsLatest})
	}
	return s
}

func compareParsers(t *testing.T, body string) outputSummary {
	t.Helper()
	want, err := listVersions(200, body, false)
	if err != nil {
		t.Fatalf("SDK parser: %v", err)
	}
	got, err := listVersions(200, body, true)
	if err != nil {
		t.Fatalf("fast parser: %v", err)
	}
	g, w := summarize(got), summarize(want)
	if !reflect.DeepEqual(g, w) {
		t.Errorf("fast parser result differs from SDK:\n got: %s\nwant: %s", dump(g), dump(w))
	}
	return g
}

func dump(s outputSummary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "truncated=%v next=%q/%q", deref(s.IsTruncated), deref(s.NextKeyMarker), deref(s.NextVersionIDMarker))
	for _, e := range s.Versions {
		fmt.Fprintf(&b, " V{%q %q %s %v %v}", e.Key, e.VersionID, e.LastModified, deref(e.Size), deref(e.IsLatest))
	}
	for _, e := range s.DeleteMarkers {
		fmt.Fprintf(&b, " D{%q %q %s %v}", e.Key, e.VersionID, e.LastModified, deref(e.IsLatest))
	}
	return b.String()
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// From the AWS documentation, including whitespace, xmlns, Owner and an
// element order mixing versions and delete markers.
const docExample = `<?xml version="1.0" encoding="UTF-8"?>

<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01">
    <Name>bucket</Name>
    <Prefix>my</Prefix>
    <KeyMarker/>
    <VersionIdMarker/>
    <MaxKeys>5</MaxKeys>
    <IsTruncated>false</IsTruncated>
    <Version>
        <Key>my-image.jpg</Key>
        <VersionId>3/L4kqtJl40Nr8X8gdRQBpUMLUo</VersionId>
        <IsLatest>true</IsLatest>
         <LastModified>2009-10-12T17:50:30.000Z</LastModified>
        <ETag>"fba9dede5f27731c9771645a39863328"</ETag>
        <Size>434234</Size>
        <StorageClass>STANDARD</StorageClass>
        <Owner>
            <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
        </Owner>
    </Version>
    <DeleteMarker>
        <Key>my-second-image.jpg</Key>
        <VersionId>03jpff543dhffds434rfdsFDN943fdsFkdmqnh892</VersionId>
        <IsLatest>true</IsLatest>
        <LastModified>2009-11-12T17:50:30.000Z</LastModified>
        <Owner>
            <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
        </Owner>    
    </DeleteMarker>
    <Version>
        <Key>my-second-image.jpg</Key>
        <VersionId>QUpfdndhfd8438MNFDN93jdnJFkdmqnh893</VersionId>
        <IsLatest>false</IsLatest>
        <LastModified>2009-10-10T17:50:30.000Z</LastModified>
        <ETag>"9b2cf535f27731c974343645a3985328"</ETag>
        <Size>166434</Size>
        <StorageClass>STANDARD</StorageClass>
        <Owner>
            <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
        </Owner>
    </Version>
    <CommonPrefixes><Prefix>photos/</Prefix></CommonPrefixes>
</ListVersionsResult>`

func TestFastParserDocExample(t *testing.T) {
	s := compareParsers(t, docExample)
	if len(s.Versions) != 2 || len(s.DeleteMarkers) != 1 {
		t.Errorf("got %d versions, %d delete markers", len(s.Versions), len(s.DeleteMarkers))
	}
}

func TestFastParserCases(t *testing.T) {
	tests := map[string]string{
		"empty":      `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`,
		"empty root": `<ListVersionsResult/>`,
		"truncated": `<ListVersionsResult><IsTruncated>true</IsTruncated>` +
			`<NextKeyMarker>b</NextKeyMarker><NextVersionIdMarker>null</NextVersionIdMarker>` +
			`<Version><Key>a</Key><VersionId>null</VersionId><Size>0</Size><LastModified>2026-01-02T03:04:05.123Z</LastModified></Version>` +
			`</ListVersionsResult>`,
		"escaped keys": `<ListVersionsResult>` +
			`<Version><Key>a&amp;b&lt;c&gt;d&quot;e&apos;f</Key><VersionId>v&#x31;</VersionId><Size>1</Size></Version>` +
			`<Version><Key>x&#38;y&#13;z</Key><VersionId>v2</VersionId><Size>2</Size></Version>` +
			`<DeleteMarker><Key><![CDATA[c<d>&]]></Key><VersionId>v3</VersionId></DeleteMarker>` +
			`<Version><Key>  spaces  </Key><VersionId>v4</VersionId><Size>3</Size></Version>` +
			`</ListVersionsResult>`,
		"comments and pi": `<?xml version="1.0"?><!-- c --><ListVersionsResult><!-- c -->` +
			`<Version><Key>a<!-- c -->b</Key><VersionId>v</VersionId><Size>9223372036854775807</Size></Version>` +
			`<?pi x?></ListVersionsResult>`,
		"empty elements": `<ListVersionsResult><NextKeyMarker/><Version><Key/><VersionId></VersionId></Version></ListVersionsResult>`,
		"nested unknown": `<ListVersionsResult><Version><RestoreStatus><IsRestoreInProgress>false</IsRestoreInProgress>` +
			`<Key>not this</Key></RestoreStatus><Key>k</Key></Version></ListVersionsResult>`,
		"timestamp formats": `<ListVersionsResult>` +
			`<Version><Key>a</Key><LastModified>2026-01-02T03:04:05Z</LastModified></Version>` +
			`<Version><Key>b</Key><LastModified>2026-01-02T03:04:05.123456Z</LastModified></Version>` +
			`<Version><Key>c</Key><LastModified>2024-02-29T23:59:59.999Z</LastModified></Version>` +
			`</ListVersionsResult>`,
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) { compareParsers(t, body) })
	}
}

func TestFastParserErrorResponse(t *testing.T) {
	// non-2xx responses are handled by the SDK, with and without fast parser
	body := `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>`
	for _, fast := range []bool{false, true} {
		_, err := listVersions(404, body, fast)
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchBucket" {
			t.Errorf("fast=%v: error = %v, want NoSuchBucket", fast, err)
		}
	}
}

func TestFastParserErrorWith200(t *testing.T) {
	body := `<Error><Code>InternalError</Code><Message>oops</Message></Error>`
	_, err := listVersions(200, body, true)
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "InternalError" {
		t.Errorf("error = %v, want InternalError", err)
	}
}

func TestFastParserMalformed(t *testing.T) {
	for _, body := range []string{
		``,
		`<ListVersionsResult>`,
		`<ListVersionsResult><Version><Key>a</Key></Version>`,
		`<ListVersionsResult><Version><Key>a</Version></ListVersionsResult>`,
		`<ListVersionsResult><IsTruncated>maybe</IsTruncated></ListVersionsResult>`,
		`<ListVersionsResult><Version><Size>x</Size></Version></ListVersionsResult>`,
		`<ListVersionsResult><Version><LastModified>yesterday</LastModified></Version></ListVersionsResult>`,
		`<ListVersionsResult><Version><Key>&foo;</Key></Version></ListVersionsResult>`,
		`<ListVersionsResult><Version><Key>a<b/></Key></Version></ListVersionsResult>`,
		`<Other/>`,
		`<!DOCTYPE x><ListVersionsResult/>`,
	} {
		if _, err := parseListObjectVersions(body); !errors.Is(err, errMalformed) {
			t.Errorf("%q: error = %v, want errMalformed", body, err)
		}
	}
}

func TestParseTime(t *testing.T) {
	for _, s := range []string{
		"2026-01-02T03:04:05.123Z",
		"2024-02-29T00:00:00.000Z",
		"2026-01-02T03:04:05Z",
	} {
		got, err := parseTime(s)
		want, _ := time.Parse(time.RFC3339Nano, s)
		if err != nil || !got.Equal(want) || got.Location() != time.UTC {
			t.Errorf("parseTime(%q) = %v, %v; want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"2026-02-30T00:00:00.000Z", "2026-13-01T00:00:00.000Z", "2026-01-01T24:00:00.000Z"} {
		if _, err := parseTime(s); err == nil {
			t.Errorf("parseTime(%q) succeeded, want error", s)
		}
	}
}

func escapeXML(s string) string {
	var b bytes.Buffer
	xml.EscapeText(&b, []byte(s))
	return b.String()
}

func FuzzFastParserKeys(f *testing.F) {
	f.Add("a&b<c>", "v1", int64(5), false)
	f.Add("", "null", int64(0), true)
	f.Fuzz(func(t *testing.T, key, versionID string, size int64, deleteMarker bool) {
		if !utf8Printable(key) || !utf8Printable(versionID) || size < 0 {
			t.Skip()
		}
		entry := fmt.Sprintf(`<Version><Key>%s</Key><VersionId>%s</VersionId><Size>%d</Size><LastModified>2026-01-02T03:04:05.000Z</LastModified></Version>`,
			escapeXML(key), escapeXML(versionID), size)
		if deleteMarker {
			entry = fmt.Sprintf(`<DeleteMarker><Key>%s</Key><VersionId>%s</VersionId></DeleteMarker>`, escapeXML(key), escapeXML(versionID))
		}
		s := compareParsers(t, `<ListVersionsResult>`+entry+`</ListVersionsResult>`)
		var got string
		if deleteMarker {
			got = s.DeleteMarkers[0].Key
		} else {
			got = s.Versions[0].Key
		}
		if got != key {
			t.Errorf("key = %q, want %q", got, key)
		}
	})
}

// utf8Printable reports whether s only contains characters allowed in XML
// documents and not altered by XML newline normalization.
func utf8Printable(s string) bool {
	for _, r := range s {
		if r == 0xFFFD || r < 0x20 && r != '\t' && r != '\n' {
			return false
		}
	}
	return true
}

func FuzzFastParserNoPanic(f *testing.F) {
	f.Add(docExample)
	f.Add(`<ListVersionsResult><Version><Key>a&amp;</Key></Version></ListVersionsResult>`)
	f.Fuzz(func(t *testing.T, doc string) {
		parseListObjectVersions(doc)
	})
}

func benchmarkDoc(n int) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><Prefix></Prefix><KeyMarker></KeyMarker><VersionIdMarker></VersionIdMarker><NextKeyMarker>z</NextKeyMarker><NextVersionIdMarker>x</NextVersionIdMarker><MaxKeys>1000</MaxKeys><IsTruncated>true</IsTruncated>`)
	for i := range n {
		fmt.Fprintf(&b, `<Version><ETag>&quot;fba9dede5f27731c9771645a39863328&quot;</ETag><IsLatest>true</IsLatest><Key>some/prefix/path/object-%06d.dat</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><Owner><ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID></Owner><Size>%d</Size><StorageClass>STANDARD</StorageClass><VersionId>3/L4kqtJl40Nr8X8gdRQBpUMLUo%06d</VersionId></Version>`, i, i*1000, i)
	}
	b.WriteString(`</ListVersionsResult>`)
	return b.String()
}

func TestBenchmarkDoc(t *testing.T) {
	if s := compareParsers(t, benchmarkDoc(50)); len(s.Versions) != 50 {
		t.Errorf("got %d versions", len(s.Versions))
	}
}

func benchmarkClient(b *testing.B, fast bool) {
	doc := benchmarkDoc(1000)
	client := newTestClient(200, doc, fast)
	in := &s3.ListObjectVersionsInput{Bucket: aws.String("bucket")}
	b.SetBytes(int64(len(doc)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := client.ListObjectVersions(context.Background(), in); err != nil {
			b.Fatal(err)
		}
	}
}

// Both benchmarks include the full SDK middleware stack; they differ only in
// the response parser. One iteration is one page of 1000 versions.
func BenchmarkListObjectVersionsSDK(b *testing.B)  { benchmarkClient(b, false) }
func BenchmarkListObjectVersionsFast(b *testing.B) { benchmarkClient(b, true) }
