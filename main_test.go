package main

import (
	"testing"
	"time"
)

func TestNewHTTPClient(t *testing.T) {
	tests := []struct{ workers, wantPerHost, wantTotal int }{
		{1, 10, 100}, // SDK defaults are kept as a minimum
		{16, 16, 100},
		{200, 200, 200},
	}
	for _, tt := range tests {
		tr := newHTTPClient(tt.workers).GetTransport()
		if tr.MaxIdleConnsPerHost != tt.wantPerHost || tr.MaxIdleConns != tt.wantTotal {
			t.Errorf("workers=%d: MaxIdleConnsPerHost=%d MaxIdleConns=%d, want %d/%d",
				tt.workers, tr.MaxIdleConnsPerHost, tr.MaxIdleConns, tt.wantPerHost, tt.wantTotal)
		}
	}
}

func TestRate(t *testing.T) {
	if got := rate(500, 2*time.Second); got != 250 {
		t.Errorf("rate = %d, want 250", got)
	}
	if got := rate(500, 0); got != 0 {
		t.Errorf("rate with zero duration = %d, want 0", got)
	}
}
