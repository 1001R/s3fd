package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	stime "github.com/aws/smithy-go/time"
	shttp "github.com/aws/smithy-go/transport/http"
)

// The SDK's generic XML deserializer accounts for most of the CPU time of a
// listing. WithFastListObjectVersions replaces it for successful
// ListObjectVersions responses with a parser specialized for this response.
// Everything else (signing, retries, error responses) is still handled by
// the SDK.
//
// Only the fields used by this tool are populated:
//   - IsTruncated, NextKeyMarker, NextVersionIdMarker
//   - Versions: Key, VersionId, Size, LastModified, IsLatest
//   - DeleteMarkers: Key, VersionId, LastModified, IsLatest
//
// Unlike the SDK, an <Error> document returned with a 2xx status is reported
// as an error instead of being parsed into an empty result.

// WithFastListObjectVersions is an s3.Options function that installs the fast
// parser for ListObjectVersions.
func WithFastListObjectVersions(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, swapListObjectVersionsDeserializer)
}

const operationDeserializerID = "OperationDeserializer"

func swapListObjectVersionsDeserializer(stack *middleware.Stack) error {
	if stack.ID() != "ListObjectVersions" {
		return nil
	}
	orig, ok := stack.Deserialize.Get(operationDeserializerID)
	if !ok {
		return fmt.Errorf("fast parser: middleware %q not found", operationDeserializerID)
	}
	_, err := stack.Deserialize.Swap(operationDeserializerID, &fastDeserializer{orig: orig})
	return err
}

type fastDeserializer struct {
	orig middleware.DeserializeMiddleware
}

func (*fastDeserializer) ID() string { return operationDeserializerID }

func (m *fastDeserializer) HandleDeserialize(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (
	middleware.DeserializeOutput, middleware.Metadata, error,
) {
	out, md, err := next.HandleDeserialize(ctx, in)
	resp, ok := out.RawResponse.(*shttp.Response)
	if err != nil || !ok || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// let the SDK handle transport errors and error responses
		return m.orig.HandleDeserialize(ctx, in, replayHandler{out, md, err})
	}
	defer resp.Body.Close()
	buf := bufPool.Get().(*bytes.Buffer)
	defer bufPool.Put(buf)
	buf.Reset()
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return out, md, &smithy.DeserializationError{Err: err}
	}
	result, err := parseListObjectVersions(buf.String())
	if err != nil {
		return out, md, &smithy.DeserializationError{Err: err}
	}
	out.Result = result
	return out, md, nil
}

// replayHandler returns a previously obtained result, so that the original
// deserializer can be applied to a response that has already been received.
type replayHandler struct {
	out middleware.DeserializeOutput
	md  middleware.Metadata
	err error
}

func (h replayHandler) HandleDeserialize(context.Context, middleware.DeserializeInput) (
	middleware.DeserializeOutput, middleware.Metadata, error,
) {
	return h.out, h.md, h.err
}

var bufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

var errMalformed = errors.New("malformed ListObjectVersions response")

// parseListObjectVersions parses the body of a successful ListObjectVersions
// response. Strings in the result share memory with doc.
func parseListObjectVersions(doc string) (*s3.ListObjectVersionsOutput, error) {
	p := &xmlParser{s: doc}
	if err := p.prolog(); err != nil {
		return nil, err
	}
	name, empty, err := p.startTag()
	if err != nil {
		return nil, err
	}
	if name == "Error" {
		return nil, p.s3Error(empty)
	}
	if name != "ListVersionsResult" {
		return nil, fmt.Errorf("%w: unexpected root element %q", errMalformed, name)
	}
	n := strings.Count(doc, "<Key>")
	out := &s3.ListObjectVersionsOutput{}
	// backing storage, so that pointer fields need no individual allocations
	st := &storage{
		strs:  make([]string, 0, 2*n+2),
		ints:  make([]int64, 0, n),
		times: make([]time.Time, 0, n),
		bools: make([]bool, 0, n+1),
	}
	if empty {
		return out, nil
	}
	err = p.children("ListVersionsResult", func(name string, empty bool) error {
		switch name {
		case "Version":
			v := types.ObjectVersion{}
			err := p.children(name, func(name string, empty bool) error {
				return p.entryField(st, name, empty, &v.Key, &v.VersionId, &v.LastModified, &v.IsLatest, &v.Size)
			}, empty)
			out.Versions = append(out.Versions, v)
			return err
		case "DeleteMarker":
			d := types.DeleteMarkerEntry{}
			err := p.children(name, func(name string, empty bool) error {
				return p.entryField(st, name, empty, &d.Key, &d.VersionId, &d.LastModified, &d.IsLatest, nil)
			}, empty)
			out.DeleteMarkers = append(out.DeleteMarkers, d)
			return err
		case "IsTruncated":
			return p.boolField(st, name, empty, &out.IsTruncated)
		case "NextKeyMarker":
			return p.stringField(st, name, empty, &out.NextKeyMarker)
		case "NextVersionIdMarker":
			return p.stringField(st, name, empty, &out.NextVersionIdMarker)
		default:
			return p.skip(name, empty)
		}
	}, false)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (p *xmlParser) entryField(st *storage, name string, empty bool, key, versionID **string, lastModified **time.Time, isLatest **bool, size **int64) error {
	switch name {
	case "Key":
		return p.stringField(st, name, empty, key)
	case "VersionId":
		return p.stringField(st, name, empty, versionID)
	case "LastModified":
		t, err := p.text(name, empty)
		if err != nil {
			return err
		}
		v, err := parseTime(t)
		if err != nil {
			return err
		}
		*lastModified = st.time(v)
	case "IsLatest":
		return p.boolField(st, name, empty, isLatest)
	case "Size":
		if size == nil {
			return p.skip(name, empty)
		}
		t, err := p.text(name, empty)
		if err != nil {
			return err
		}
		v, err := parseInt(t)
		if err != nil {
			return err
		}
		*size = st.int(v)
	default:
		return p.skip(name, empty)
	}
	return nil
}

func (p *xmlParser) stringField(st *storage, name string, empty bool, dst **string) error {
	t, err := p.text(name, empty)
	if err != nil {
		return err
	}
	*dst = st.str(t)
	return nil
}

func (p *xmlParser) boolField(st *storage, name string, empty bool, dst **bool) error {
	t, err := p.text(name, empty)
	if err != nil {
		return err
	}
	switch t {
	case "true":
		*dst = st.bool(true)
	case "false":
		*dst = st.bool(false)
	default:
		return fmt.Errorf("%w: invalid boolean %q", errMalformed, t)
	}
	return nil
}

// s3Error converts an <Error> document returned with a 2xx status.
func (p *xmlParser) s3Error(empty bool) error {
	e := &smithy.GenericAPIError{Code: "UnknownError"}
	err := p.children("Error", func(name string, empty bool) error {
		switch name {
		case "Code":
			t, err := p.text(name, empty)
			e.Code = t
			return err
		case "Message":
			t, err := p.text(name, empty)
			e.Message = t
			return err
		}
		return p.skip(name, empty)
	}, empty)
	if err != nil {
		return err
	}
	return e
}

type storage struct {
	strs  []string
	ints  []int64
	times []time.Time
	bools []bool
}

// The slices are allocated with sufficient capacity in the common case. If
// they need to grow, previously returned pointers keep pointing to the old
// backing array, which is still correct.
func (s *storage) str(v string) *string {
	s.strs = append(s.strs, v)
	return &s.strs[len(s.strs)-1]
}

func (s *storage) int(v int64) *int64 {
	s.ints = append(s.ints, v)
	return &s.ints[len(s.ints)-1]
}

func (s *storage) time(v time.Time) *time.Time {
	s.times = append(s.times, v)
	return &s.times[len(s.times)-1]
}

func (s *storage) bool(v bool) *bool {
	s.bools = append(s.bools, v)
	return &s.bools[len(s.bools)-1]
}

// xmlParser is a minimal XML parser for the documents returned by S3. It
// supports elements, attributes (ignored), character data with entity and
// character references, CDATA sections, comments and processing
// instructions. It does not support DTDs.
type xmlParser struct {
	s string
	i int
}

func (p *xmlParser) errorf(format string, args ...any) error {
	return fmt.Errorf("%w at offset %d: %s", errMalformed, p.i, fmt.Sprintf(format, args...))
}

// misc skips whitespace, comments and processing instructions.
func (p *xmlParser) misc() error {
	for {
		for p.i < len(p.s) && isSpace(p.s[p.i]) {
			p.i++
		}
		switch {
		case strings.HasPrefix(p.s[p.i:], "<?"), strings.HasPrefix(p.s[p.i:], "<!--"):
			if err := p.skipMarkup(); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func (p *xmlParser) prolog() error {
	if err := p.misc(); err != nil {
		return err
	}
	if strings.HasPrefix(p.s[p.i:], "<!") {
		return p.errorf("DTDs are not supported")
	}
	return nil
}

// startTag parses a start tag at the current position and returns the
// element name and whether it is an empty-element tag (<a/>).
func (p *xmlParser) startTag() (name string, empty bool, err error) {
	if p.i >= len(p.s) || p.s[p.i] != '<' {
		return "", false, p.errorf("expected start tag")
	}
	p.i++
	start := p.i
	for p.i < len(p.s) && isNameByte(p.s[p.i]) {
		p.i++
	}
	if p.i == start {
		return "", false, p.errorf("invalid element name")
	}
	name = p.s[start:p.i]
	// attributes are skipped; quoted values may contain '>' and '/'
	for p.i < len(p.s) {
		switch c := p.s[p.i]; c {
		case '>':
			p.i++
			return name, false, nil
		case '/':
			if p.i+1 < len(p.s) && p.s[p.i+1] == '>' {
				p.i += 2
				return name, true, nil
			}
			return "", false, p.errorf("unexpected '/' in tag %q", name)
		case '"', '\'':
			end := strings.IndexByte(p.s[p.i+1:], c)
			if end < 0 {
				return "", false, p.errorf("unterminated attribute value")
			}
			p.i += end + 2
		default:
			p.i++
		}
	}
	return "", false, p.errorf("unterminated tag %q", name)
}

func (p *xmlParser) endTag(name string) error {
	if !strings.HasPrefix(p.s[p.i:], "</") {
		return p.errorf("expected end tag for %q", name)
	}
	p.i += 2
	if !strings.HasPrefix(p.s[p.i:], name) {
		return p.errorf("expected end tag for %q", name)
	}
	p.i += len(name)
	for p.i < len(p.s) && isSpace(p.s[p.i]) {
		p.i++
	}
	if p.i >= len(p.s) || p.s[p.i] != '>' {
		return p.errorf("expected end tag for %q", name)
	}
	p.i++
	return nil
}

// children calls fn for each child element of the element name, whose start
// tag has just been consumed, and consumes its end tag. fn must consume the
// child element including its end tag. Character data between child
// elements must be whitespace.
func (p *xmlParser) children(name string, fn func(name string, empty bool) error, empty bool) error {
	if empty {
		return nil
	}
	for {
		if err := p.misc(); err != nil {
			return err
		}
		if strings.HasPrefix(p.s[p.i:], "</") {
			return p.endTag(name)
		}
		if p.i >= len(p.s) || p.s[p.i] != '<' || strings.HasPrefix(p.s[p.i:], "<!") {
			return p.errorf("unexpected content in %q", name)
		}
		child, childEmpty, err := p.startTag()
		if err != nil {
			return err
		}
		if err := fn(child, childEmpty); err != nil {
			return err
		}
	}
}

// text returns the character data of a leaf element whose start tag has just
// been consumed, and consumes its end tag.
func (p *xmlParser) text(name string, empty bool) (string, error) {
	if empty {
		return "", nil
	}
	end := strings.IndexByte(p.s[p.i:], '<')
	if end < 0 {
		return "", p.errorf("unterminated element %q", name)
	}
	raw := p.s[p.i : p.i+end]
	p.i += end
	if strings.HasPrefix(p.s[p.i:], "</") && strings.IndexByte(raw, '&') < 0 && strings.IndexByte(raw, '\r') < 0 {
		// fast path: plain text
		return raw, p.endTag(name)
	}
	p.i -= end
	return p.slowText(name)
}

// slowText handles text with references, CDATA sections, comments and
// carriage returns.
func (p *xmlParser) slowText(name string) (string, error) {
	var b []byte
	for {
		if p.i >= len(p.s) {
			return "", p.errorf("unterminated element %q", name)
		}
		switch c := p.s[p.i]; {
		case strings.HasPrefix(p.s[p.i:], "</"):
			return string(b), p.endTag(name)
		case strings.HasPrefix(p.s[p.i:], "<![CDATA["):
			end := strings.Index(p.s[p.i+9:], "]]>")
			if end < 0 {
				return "", p.errorf("unterminated CDATA section")
			}
			b = append(b, normalizeNewlines(p.s[p.i+9:p.i+9+end])...)
			p.i += 9 + end + 3
		case strings.HasPrefix(p.s[p.i:], "<!--"):
			if err := p.skipMarkup(); err != nil {
				return "", err
			}
		case c == '<':
			return "", p.errorf("unexpected element in %q", name)
		case c == '&':
			end := strings.IndexByte(p.s[p.i:], ';')
			if end < 0 {
				return "", p.errorf("unterminated reference")
			}
			var err error
			if b, err = appendReference(b, p.s[p.i+1:p.i+end]); err != nil {
				return "", p.errorf("%v", err)
			}
			p.i += end + 1
		case c == '\r':
			// XML normalizes "\r\n" and "\r" to "\n"
			b = append(b, '\n')
			p.i++
			if p.i < len(p.s) && p.s[p.i] == '\n' {
				p.i++
			}
		default:
			b = append(b, c)
			p.i++
		}
	}
}

func normalizeNewlines(s string) string {
	if strings.IndexByte(s, '\r') < 0 {
		return s
	}
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.ReplaceAll(s, "\r", "\n")
}

func appendReference(b []byte, ref string) ([]byte, error) {
	switch ref {
	case "amp":
		return append(b, '&'), nil
	case "lt":
		return append(b, '<'), nil
	case "gt":
		return append(b, '>'), nil
	case "quot":
		return append(b, '"'), nil
	case "apos":
		return append(b, '\''), nil
	}
	if len(ref) < 2 || ref[0] != '#' {
		return nil, fmt.Errorf("unknown entity &%s;", ref)
	}
	var n uint64
	var err error
	if ref[1] == 'x' {
		n, err = strconv.ParseUint(ref[2:], 16, 32)
	} else {
		n, err = strconv.ParseUint(ref[1:], 10, 32)
	}
	if err != nil || !utf8.ValidRune(rune(n)) {
		return nil, fmt.Errorf("invalid character reference &%s;", ref)
	}
	return utf8.AppendRune(b, rune(n)), nil
}

// skip skips the element name, whose start tag has just been consumed.
func (p *xmlParser) skip(name string, empty bool) error {
	if empty {
		return nil
	}
	for {
		end := strings.IndexByte(p.s[p.i:], '<')
		if end < 0 {
			return p.errorf("unterminated element %q", name)
		}
		p.i += end
		switch {
		case strings.HasPrefix(p.s[p.i:], "</"):
			return p.endTag(name)
		case strings.HasPrefix(p.s[p.i:], "<![CDATA["), strings.HasPrefix(p.s[p.i:], "<!--"), strings.HasPrefix(p.s[p.i:], "<?"):
			if err := p.skipMarkup(); err != nil {
				return err
			}
		default:
			child, childEmpty, err := p.startTag()
			if err != nil {
				return err
			}
			if err := p.skip(child, childEmpty); err != nil {
				return err
			}
		}
	}
}

// skipMarkup skips a CDATA section, comment or processing instruction at the
// current position.
func (p *xmlParser) skipMarkup() error {
	var start, term string
	switch {
	case strings.HasPrefix(p.s[p.i:], "<![CDATA["):
		start, term = "<![CDATA[", "]]>"
	case strings.HasPrefix(p.s[p.i:], "<!--"):
		start, term = "<!--", "-->"
	default:
		start, term = "<?", "?>"
	}
	end := strings.Index(p.s[p.i+len(start):], term)
	if end < 0 {
		return p.errorf("unterminated %s", start)
	}
	p.i += len(start) + end + len(term)
	return nil
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func isNameByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '_' || c == '-' || c == '.' || c == ':' || c >= 0x80
}

func parseInt(s string) (int64, error) {
	if len(s) == 0 || len(s) > 18 {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: invalid integer %q", errMalformed, s)
		}
		return v, nil
	}
	var v int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			v, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("%w: invalid integer %q", errMalformed, s)
			}
			return v, nil
		}
		v = v*10 + int64(c-'0')
	}
	return v, nil
}

// parseTime parses timestamps of the form 2006-01-02T15:04:05.000Z quickly
// and falls back to the SDK's parser for any other format.
func parseTime(s string) (time.Time, error) {
	if len(s) == 24 && s[4] == '-' && s[7] == '-' && s[10] == 'T' && s[13] == ':' &&
		s[16] == ':' && s[19] == '.' && s[23] == 'Z' {
		year, ok1 := digits(s[0:4])
		month, ok2 := digits(s[5:7])
		day, ok3 := digits(s[8:10])
		hour, ok4 := digits(s[11:13])
		minute, ok5 := digits(s[14:16])
		sec, ok6 := digits(s[17:19])
		ms, ok7 := digits(s[20:23])
		if ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7 &&
			month >= 1 && month <= 12 && day >= 1 && day <= 31 && hour < 24 && minute < 60 && sec < 60 {
			t := time.Date(year, time.Month(month), day, hour, minute, sec, ms*int(time.Millisecond), time.UTC)
			if t.Day() == day {
				return t, nil
			}
		}
	}
	t, err := stime.ParseDateTime(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid timestamp %q", errMalformed, s)
	}
	return t, nil
}

func digits(s string) (int, bool) {
	v := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int(c-'0')
	}
	return v, true
}
