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

| Flag        | Default                        | Description                                  |
|-------------|--------------------------------|----------------------------------------------|
| `-bucket`   | (required)                     | Bucket to list                               |
| `-region`   | from AWS config / `AWS_REGION` | AWS region of the bucket                     |
| `-workers`  | `16`                           | Number of concurrent workers (see below)     |
| `-progress` | `10s`                          | Interval for progress logs, `0` disables     |

Credentials are resolved with the default AWS SDK chain (environment, shared
config/profile, SSO, instance role, ...). The caller needs
`s3:ListBucketVersions` on the bucket.

Progress (entries listed and entries/s in the last interval), a final summary
and errors are logged to stderr. The exit code is non-zero if any request
fails or the run is cancelled (Ctrl-C); the output is incomplete in that case.

### Choosing the number of workers

Listing is I/O-bound: a worker spends almost all of its time waiting for S3,
so the number of CPU cores hardly matters (one core can keep roughly 10–20
workers busy). What limits throughput in practice:

- **S3 request rate**: S3 throttles at roughly 5,500 read requests per second
  per prefix, returning `503 SlowDown`. The SDK retries a few times, but heavy
  throttling can make the run fail.
- **Latency**: each page of 1,000 entries takes one round trip. Running in the
  bucket's region (e.g. on EC2) increases throughput per worker considerably.
- **Key distribution**: only up to 95 initial ranges exist (one per printable
  character); additional workers start idle and receive work through splits.
- **Output**: all lines go through a single buffered writer. Redirect stdout
  to a file or a fast pipe rather than a terminal.

Recommendation: start with the default of 16 (or 32 when running inside
AWS), then try e.g. 8, 16, 32 and 64 and watch `entriesPerSec` in the
progress logs. Stop increasing once throughput stops growing or `SlowDown`
errors appear. More than 64–128 workers rarely helps.

The HTTP client keeps at least one idle connection per worker, so
connections to S3 are reused instead of being re-established.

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

## Development

```sh
go test -race ./...                              # unit tests (no AWS access needed)
go test -run '^$' -fuzz FuzzSplitKey -fuzztime 30s .
```

Tests use an in-memory fake implementing `ListObjectVersionsAPI`, which
emulates S3 pagination. It uses exclusive `KeyMarker` semantics like real S3,
and can optionally emulate inclusive semantics to check the safeguard filter.

## License

See [LICENSE](LICENSE).
