package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"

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
	numWorkers := flag.Int("workers", 4, "number of concurrent workers")
	flag.Parse()
	if *bucket == "" {
		flag.Usage()
		return fmt.Errorf("-bucket is required")
	}
	if *numWorkers < 1 {
		return fmt.Errorf("-workers must be at least 1")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var opts []func(*config.LoadOptions) error
	if *region != "" {
		opts = append(opts, config.WithRegion(*region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return fmt.Errorf("unable to load SDK config: %w", err)
	}

	out := NewOutput(os.Stdout)
	err = Run(ctx, s3.NewFromConfig(cfg), *bucket, *numWorkers, out)
	if ferr := out.Flush(); err == nil {
		err = ferr
	}
	return err
}
