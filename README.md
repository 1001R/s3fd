# s3fd

`s3fd` lists **all object versions and delete markers** of a (large) Amazon S3
bucket, faster than a single sequential `ListObjectVersions` pagination.

S3 listings are inherently sequential: every page depends on the marker returned
by the previous one. `s3fd` gets around this by splitting the key space into
ranges and listing them concurrently. Whenever a worker becomes idle, a busy
worker splits its remaining range in half and hands the upper part over, so
all workers stay busy even if the keys are very unevenly distributed.

## Usage

```sh
go build
./s3fd -bucket my-bucket [-region eu-west-1] [-workers 32] > listing.tsv
```

| Flag           | Default                        | Description                                   |
|----------------|--------------------------------|-----------------------------------------------|
| `-bucket`      | (required)                     | Bucket to list                                |
| `-region`      | from AWS config / `AWS_REGION` | AWS region of the bucket                      |
| `-workers`     | `32`                           | Number of concurrent workers (see below)      |
| `-max-retries` | `10`                           | Maximum retries per request (e.g. throttling) |
| `-retry-mode`  | `adaptive`                     | `adaptive` or `standard` (see below)          |
| `-progress`    | `10s`                          | Interval for progress logs, `0` disables      |
| `-cpuprofile`  | (none)                         | Write a CPU profile to the given file         |
| `-sdk-parser`  | `false`                        | Use the AWS SDK's response parser (slow)      |

Credentials are resolved with the default AWS SDK chain (environment, shared
config/profile, SSO, instance role, ...). The caller needs
`s3:ListBucketVersions` on the bucket.

Progress (entries listed, entries and requests per second, throttled
attempts and retries in the last interval), a final summary and errors are
logged to stderr. The exit code is non-zero if any request
fails or the run is cancelled (Ctrl-C); the output is incomplete in that case.

### Choosing the number of workers

The default of 32 workers is a good starting point. Measured on EC2 (4 cores,
in the bucket's region, output to `/dev/null`):

| Parser          | Workers | Entries/s | CPU             | Notes                     |
|-----------------|---------|-----------|-----------------|---------------------------|
| SDK             | 16      | ~68k      | all cores > 95% | CPU-bound                 |
| SDK             | 32      | ~70k      | not measured    | CPU-bound                 |
| built-in        | 48      | ~350k     | ~40%            | ~350 requests/s           |
| built-in        | 64      | peak ~450k, then < 70k | –  | throttled by S3 (`SlowDown`) |

With the built-in parser the limit is **S3's request rate**, not the CPU. For
listing, S3 throttled at roughly 400–500 requests per second on the measured
bucket. That is far below the documented 5,500 requests per second per prefix,
which apply to GET/HEAD requests. S3 partitions buckets internally and adapts
its limits over time, so the limit differs between buckets. More workers or
cores do not help beyond that point.

Throttling slows the run down rather than failing it: requests are retried up
to `-max-retries` times, and the SDK's overall retry quota, which would make
requests fail under sustained throttling, is disabled. How the client reacts
to throttling depends on `-retry-mode`:

- `adaptive` (default): the SDK's adaptive mode. In addition to retrying with
  backoff, it limits the request rate of the whole client and reduces it by
  ~30% on *every* throttled response. With many workers, a burst of
  throttled responses can reduce the rate drastically, and it recovers only
  slowly. With 64 workers, throughput first peaked at ~450k entries/s and then
  dropped below 70k.
- `standard`: exponential backoff with jitter per request only; the other
  requests are not slowed down.

Which mode works better is being evaluated.

The progress logs show `requestsPerSec` as well as the number of `throttled`
attempts and `retries` in each interval; the final summary contains the
totals. To tune, try e.g. 16, 32 and 48 workers and stop increasing once
`entriesPerSec` stops growing or throttled attempts appear. Other factors:

- **Latency**: each page of 1,000 entries takes one round trip. Far from the
  bucket's region (e.g. on a laptop) more time is spent waiting per request,
  and more workers are needed for the same throughput.
- **Key distribution**: only up to 95 initial ranges exist (one per printable
  character); additional workers start idle and receive work through splits.
- **Output**: all lines go through a single buffered writer. Redirect stdout
  to a file or a fast pipe rather than a terminal.

The HTTP client keeps at least one idle connection per worker, so
connections to S3 are reused instead of being re-established.

### Profiling

To see where the CPU time goes, write a CPU profile and inspect it with
`go tool pprof`:

```sh
./s3fd -bucket my-bucket -cpuprofile cpu.prof > /dev/null
go tool pprof -top -cum s3fd cpu.prof | head -40
```

The profile is also written if the run fails or is cancelled with Ctrl-C.

### Output

One line per version / delete marker on stdout, tab-separated:

```
<key>	<version id>	<size in bytes, -1 for delete markers>	<last modified, 2006-01-02 15:04:05-07:00>
```

Lines are **not sorted**: ranges are listed concurrently. Pipe through
`sort` if you need a stable order. For unversioned buckets the version id is
`null`.

## Limitations

- **Keys must consist of printable ASCII characters only** (`0x20` ` ` to
  `0x7e` `~`). Keys with control characters, DEL or non-ASCII (UTF-8)
  characters may be missed or cause the run to fail when a range containing
  them is split.
- The split strategy only looks at key strings, not at the actual key
  distribution, so the chosen split points are not necessarily balanced.
  Ongoing re-splitting compensates for this.

## How it works

- Each `Listing` covers the half-open key range `(MinKey, MaxKey]` (empty
  `MinKey` = start of bucket, empty `MaxKey` = end of bucket). It uses `MinKey`
  as `KeyMarker`, which S3 treats as exclusive (verified against a real
  bucket), so a key equal to a split boundary is listed only by the lower
  range. As a safeguard, listings also filter out keys `<= MinKey`.
- Initially the printable ASCII range is divided evenly between the workers.
- After each page, a worker checks whether some other worker is idle. If so,
  it computes a key between its current position and `MaxKey`
  (`SplitKey`), shrinks its own range, and queues the upper part.
- The run finishes when all ranges are done.

## Response parsing

Successful `ListObjectVersions` responses are parsed by a small built-in XML
parser (`fastparse.go`) instead of the SDK's generic deserializer. The SDK is
still used for everything else: credentials, signing, retries, endpoints and
error responses (any non-2xx status is handed to the SDK's parser).

The parser only fills in the fields s3fd needs (keys, version ids, sizes,
timestamps, `IsLatest` and the pagination markers). Unlike the SDK, it reports
an S3 `<Error>` document sent with status 200 as an error. Use `-sdk-parser`
to switch back to the SDK's parser, e.g. to rule out a parser problem.

On EC2 this raised throughput from ~70k to ~350k entries/s (see above).
Local benchmark (one page of 1,000 versions, including the SDK's middleware):

| Parser      | Time per page | Allocations per page |
|-------------|---------------|----------------------|
| SDK         | ~4.9 ms       | ~113,000             |
| built-in    | ~0.45 ms      | ~340                 |

## Development

```sh
go test -race ./...                              # unit tests (no AWS access needed)
go test -run '^$' -fuzz FuzzSplitKey -fuzztime 30s .
go test -run '^$' -fuzz FuzzFastParserKeys -fuzztime 30s .
go test -run '^$' -fuzz FuzzFastParserNoPanic -fuzztime 30s .
go test -run '^$' -bench ListObjectVersions .   # SDK vs. built-in parser
```

Tests use an in-memory fake implementing `ListObjectVersionsAPI`, which
emulates S3 pagination. It uses exclusive `KeyMarker` semantics like real S3,
and can optionally emulate inclusive semantics to check the safeguard filter.
The response parser is tested by running a real S3 client against canned HTTP
responses with both parsers and comparing the results.

## License

See [LICENSE](LICENSE).
