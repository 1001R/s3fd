package main

import (
	"bufio"
	"io"
	"strconv"
	"sync"
	"time"
)

const timeFormat = "2006-01-02 15:04:05-07:00"

// Entry is a single object version or delete marker (Size == -1).
type Entry struct {
	Key          string
	VersionID    string
	Size         int64
	LastModified time.Time
}

// Output serializes writes from multiple workers into a buffered writer.
type Output struct {
	mu    sync.Mutex
	w     *bufio.Writer
	buf   []byte
	count int64
}

func NewOutput(w io.Writer) *Output {
	return &Output{w: bufio.NewWriterSize(w, 1<<16)}
}

// Write writes all entries as one block, one tab-separated line each.
func (o *Output) Write(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, e := range entries {
		b := o.buf[:0]
		b = append(b, e.Key...)
		b = append(b, '\t')
		b = append(b, e.VersionID...)
		b = append(b, '\t')
		b = strconv.AppendInt(b, e.Size, 10)
		b = append(b, '\t')
		b = e.LastModified.AppendFormat(b, timeFormat)
		b = append(b, '\n')
		o.buf = b
		if _, err := o.w.Write(b); err != nil {
			return err
		}
		o.count++
	}
	return nil
}

// Count returns the number of entries written so far.
func (o *Output) Count() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.count
}

func (o *Output) Flush() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.w.Flush()
}
