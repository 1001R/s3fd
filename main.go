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

	"github.com/aws/aws-sdk-go-v2/aws"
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
	slog.SetDefault(
		slog.New(
			slog.NewTextHandler(
				os.Stderr,
				&slog.HandlerOptions{Level: slog.LevelInfo},
			),
		),
	)
	bucket := flag.String("bucket", "", "S3 bucket to list (required)")
	region := flag.String("region", "", "AWS region (default: from AWS config/environment)")
	numWorkers := flag.Int("workers", 32, "number of concurrent workers")
	maxRetries := flag.Int("max-retries", 10, "maximum number of retries per request, e.g. when throttled by S3")
	progress := flag.Duration("progress", 10*time.Second, "interval for progress logs (0 disables them)")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile to `file`")
	sdkParser := flag.Bool("sdk-parser", false, "parse responses with the (slower) AWS SDK parser instead of the built-in one")
	flag.Parse()
	if *bucket == "" {
		flag.Usage()
		return fmt.Errorf("-bucket is required")
	}
	if *numWorkers < 1 {
		return fmt.Errorf("-workers must be at least 1")
	}
	if *maxRetries < 0 {
		return fmt.Errorf("-max-retries must not be negative")
	}
	stats := &RetryStats{}
	retryer := newRetryer(*maxRetries, stats)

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
		config.WithRetryer(func() aws.Retryer { return retryer }),
	}
	if *region != "" {
		opts = append(opts, config.WithRegion(*region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return fmt.Errorf("unable to load SDK config: %w", err)
	}

	var s3Opts []func(*s3.Options)
	if !*sdkParser {
		s3Opts = append(s3Opts, WithFastListObjectVersions)
	}
	client := s3.NewFromConfig(cfg, s3Opts...)

	out := NewOutput(os.Stdout)
	start := time.Now()
	var throttles *ThrottleRegistry
	if *progress > 0 {
		throttles = NewThrottleRegistry()
		done := make(chan struct{})
		defer close(done)
		go logProgress(out, stats, throttles, start, *progress, done)
	}
	err = Run(ctx, client, *bucket, *numWorkers, out, throttles)
	if ferr := out.Flush(); err == nil {
		err = ferr
	}
	elapsed := time.Since(start)
	slog.Info("finished", "entries", out.Count(), "elapsed", elapsed.Round(time.Millisecond),
		"entriesPerSec", rate(out.Count(), elapsed), "requests", stats.Attempts.Load(),
		"throttled", stats.Throttled.Load(), "retries", stats.Retries.Load(), "ok", err == nil)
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

// maxLoggedThrottledRanges is the maximum number of throttled ranges logged
// per progress interval.
const maxLoggedThrottledRanges = 5

// logProgress periodically logs the number of entries written, the rates of
// entries and requests in the last interval, the number of throttled
// attempts and retries in the last interval. The most throttled key ranges of
// the interval are logged in separate lines.
func logProgress(out *Output, stats *RetryStats, throttles *ThrottleRegistry, start time.Time, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var lastEntries, lastAttempts, lastThrottled, lastRetries int64
	lastTime := start
	for {
		select {
		case <-done:
			return
		case now := <-ticker.C:
			entries := out.Count()
			attempts, throttled, retries := stats.Attempts.Load(), stats.Throttled.Load(), stats.Retries.Load()
			d := now.Sub(lastTime)
			attrs := []any{"entries", entries,
				"entriesPerSec", rate(entries-lastEntries, d),
				"requestsPerSec", rate(attempts-lastAttempts, d),
				"throttled", throttled - lastThrottled,
				"retries", retries - lastRetries}
			ranges := throttles.Take()
			attrs = append(attrs, "throttledRanges", len(ranges))
			slog.Info("progress", attrs...)
			for _, r := range ranges[:min(len(ranges), maxLoggedThrottledRanges)] {
				slog.Info("throttled range", "throttled", r.Count,
					"minKey", r.MinKey, "position", r.Position, "maxKey", r.MaxKey)
			}
			lastEntries, lastAttempts, lastThrottled, lastRetries = entries, attempts, throttled, retries
			lastTime = now
		}
	}
}

func rate(n int64, d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(float64(n) / d.Seconds())
}
