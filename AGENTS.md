# AGENTS.md

Guidance for AI coding agents working on this repository.

## Project

`s3fd` is a single-package Go CLI (`package main`) that lists all object
versions and delete markers of an S3 bucket concurrently by splitting the key
space. See README.md for user-facing behavior.

## Layout

- `main.go`: flag parsing, AWS config (HTTP client sized to the worker
  count), progress logging, wiring. Keep it thin.
- `retry.go`: retryer (standard backoff, no retry quota) and
  `countingRetryer`, which counts attempts, throttled attempts and retries
  (`RetryStats`) for the progress logs. The wrapper must implement
  `aws.RetryerV2`, otherwise the SDK bypasses `GetAttemptToken`.
- `throttle.go`: attributes throttled attempts to listings.
  `Listing.NextPage` puts a recorder callback into the request context; the
  retryer calls it (synchronously, in the worker's goroutine) for each
  throttled attempt; `ThrottleRegistry` collects the ranges for the progress
  logs.
- `worker.go`: `Run` and the scheduler (worker pool, idle tokens, splitting,
  error propagation and cancellation).
- `s3list.go`: `Listing` paginates one key range `(MinKey, MaxKey]`;
  `ListObjectVersionsAPI` is the S3 client interface.
- `s3keys.go`: pure key-space logic (`SplitKey`, `InitialBoundaries`).
- `output.go`: thread-safe, buffered TSV output.
- `fastparse.go`: fast parser for successful `ListObjectVersions` responses,
  installed by swapping the SDK's `OperationDeserializer` middleware
  (`WithFastListObjectVersions`); `-sdk-parser` disables it.
- `*_test.go`: tests. `fake_s3_test.go` contains the in-memory S3 fake.

## Commands

```sh
gofmt -l .                 # must print nothing
go vet ./...
go test -race ./...        # must pass, needs no AWS access
go test -run '^$' -fuzz FuzzSplitKey -fuzztime 30s .   # after touching s3keys.go
go test -run '^$' -fuzz FuzzFastParserKeys -fuzztime 30s .     # after touching fastparse.go
go test -run '^$' -fuzz FuzzFastParserNoPanic -fuzztime 30s .
go test -run '^$' -bench ListObjectVersions .                  # parser performance
```

The Go version is pinned in `go.mod` / `mise.toml`.

## Invariants (do not break)

- Keys are assumed to be **printable ASCII** (`0x20`..`0x7e`).
- Ranges are half-open `(MinKey, MaxKey]`; empty `MinKey`/`MaxKey` mean
  unbounded. Every key must be listed by exactly one range. S3's `KeyMarker`
  (without `VersionIdMarker`) is exclusive (verified against real S3), which
  is what makes `MinKey` exclusive. Listings additionally filter out keys
  `<= MinKey` as a safeguard; keep that filter.
- `SplitKey(lo, hi)` returns `k` with `lo < k < hi` or `""` if none exists.
- Scheduler: idle tokens + queued listings + active listings == number of
  workers at all times, so sends on `listings` and `idle` never block and
  splits only happen when a worker is truly idle. Every finished listing must
  return exactly one token; do not make that conditional. `pending` must be
  incremented before a new listing is queued. `TestRunNoSplits` guards this.
- Errors must not panic: report via `scheduler.fail`, which cancels the
  context; `Run` returns the first error, or the parent context's error if
  the run was cancelled externally (incomplete output must never return nil).
  After cancellation, listings are skipped/stopped without further requests
  and follow-up `context canceled` errors are logged at debug level only, but
  each listing must still call `pending.Done()` and return its idle token.
- Output lines must only be written via `Output`, never directly to stdout.
- Concurrency is fixed (`-workers`); there is deliberately no adaptive
  throttling control. Reactive strategies (the SDK's adaptive retry mode, a
  global AIMD controller) collapsed throughput on a real bucket (see README).
  Do not reintroduce them without measurements against real S3.
- The fast parser must produce the same values as the SDK for every field it
  populates (`compareParsers` in `fastparse_test.go`). Non-2xx responses must
  always be delegated to the SDK's deserializer. If `Listing` starts using a
  new response field, add it to the parser and to `summarize` in the tests.

## Conventions

- Standard Go style; log with `log/slog` to stderr, data only to stdout.
- New S3 interaction must go through `ListObjectVersionsAPI` (or a similarly
  small interface) so that it can be tested with the fake.
- Add a regression test for every bug fix; for scheduler changes, extend
  `TestRun` and run with `-race`.
