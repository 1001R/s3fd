package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/pprof"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	bucket := flag.String("bucket", "", "S3 bucket to list (required)")
	region := flag.String("region", "", "AWS region (default: from AWS config/environment)")
	numWorkers := flag.Int("workers", 16, "number of concurrent workers")
	progress := flag.Duration("progress", 10*time.Second, "interval for progress logs (0 disables them)")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile to `file`")
	flag.Parse()
	if *bucket == "" {
		flag.Usage()
		return fmt.Errorf("-bucket is required")
	}
	if *numWorkers < 1 {
		return fmt.Errorf("-workers must be at least 1")
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return fmt.Errorf("cpuprofile: %w", err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			return fmt.Errorf("cpuprofile: %w", err)
		}
		defer pprof.StopCPUProfile()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	opts := []func(*config.LoadOptions) error{
		config.WithHTTPClient(newHTTPClient(*numWorkers)),
	}
	if *region != "" {
		opts = append(opts, config.WithRegion(*region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return fmt.Errorf("unable to load SDK config: %w", err)
	}

	out := NewOutput(os.Stdout)
	start := time.Now()
	if *progress > 0 {
		done := make(chan struct{})
		defer close(done)
		go logProgress(out, start, *progress, done)
	}
	err = Run(ctx, s3.NewFromConfig(cfg), *bucket, *numWorkers, out)
	if ferr := out.Flush(); err == nil {
		err = ferr
	}
	elapsed := time.Since(start)
	slog.Info("finished", "entries", out.Count(), "elapsed", elapsed.Round(time.Millisecond),
		"entriesPerSec", rate(out.Count(), elapsed), "ok", err == nil)
	return err
}

// newHTTPClient returns the SDK's default HTTP client, but keeps enough idle
// connections so that every worker can reuse its connection to S3.
func newHTTPClient(numWorkers int) *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConnsPerHost = max(t.MaxIdleConnsPerHost, numWorkers)
		t.MaxIdleConns = max(t.MaxIdleConns, numWorkers)
	})
}

func logProgress(out *Output, start time.Time, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var last int64
	lastTime := start
	for {
		select {
		case <-done:
			return
		case now := <-ticker.C:
			n := out.Count()
			slog.Info("progress", "entries", n, "entriesPerSec", rate(n-last, now.Sub(lastTime)))
			last, lastTime = n, now
		}
	}
}

func rate(n int64, d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(float64(n) / d.Seconds())
}
