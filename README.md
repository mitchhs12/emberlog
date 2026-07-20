# EmberLog

**A crash-safe, partitioned log broker written in Rust.**

EmberLog combines Kafka-inspired append-only partitions and offsets with Loki-inspired labeled streams and HTTP APIs. Records flow through bounded per-partition queues into checksummed, segmented write-ahead logs. A successful ingest response is sent only after the relevant WAL data has been synchronized to disk.

It is deliberately a focused single-node system, not a toy distributed-system claim: version 0.1 has fixed partitions, no replication, no Kafka wire protocol, and only equality label selectors plus one literal line filter rather than full LogQL.

## Why this project is interesting

- **Durable acknowledgement:** group commits amortize `fsync` cost without acknowledging memory-only writes.
- **Crash recovery:** startup validates frame versions, offsets, and CRC32 checksums, truncating only an incomplete final frame.
- **Bounded overload behavior:** fixed writer queues reject excess work instead of allowing unbounded memory growth.
- **Stable partition ordering:** canonical stream labels map deterministically to a partition and per-partition offset.
- **Disk-backed queries:** bounded scans avoid loading the full log history into memory.
- **Operational visibility:** Prometheus metrics, structured tracing, partition health, and live SSE tailing are built in.

## Quick start

The repository pins Rust 1.91.1. Start a local node:

```bash
cargo run -- serve
```

In another terminal, push and query records through the CLI:

```bash
cargo run -- push \
  --label service=checkout \
  --label level=info \
  "payment authorized"

cargo run -- query \
  --selector '{service="checkout"}' \
  --limit 100
```

Follow newly committed records:

```bash
cargo run -- tail --selector '{service="checkout"}'
```

Or run the guided demonstration, which builds EmberLog and uses an isolated temporary data directory:

```bash
./scripts/demo.sh
```

### Docker Compose

```bash
docker compose up --build -d
curl --fail http://127.0.0.1:3100/readyz
docker compose logs --follow emberlog
```

The Compose service persists WAL segments in the `emberlog-data` named volume. It runs as an unprivileged user with a read-only root filesystem.

## Use the HTTP API

### Native ingestion

`POST /v1/records` accepts one or more records. Omit `timestamp_ns` to use the server's current time.

```bash
curl --fail-with-body --silent --show-error \
  -H 'content-type: application/json' \
  -X POST http://127.0.0.1:3100/v1/records \
  --data-binary @- <<'JSON'
{
  "records": [
    {
      "labels": {"service": "checkout", "level": "error"},
      "line": "card processor timed out"
    },
    {
      "labels": {"service": "checkout", "level": "info"},
      "line": "retry scheduled"
    }
  ]
}
JSON
```

A successful response identifies the durable position assigned to every input record:

```json
{
  "accepted": 2,
  "durability": "fsync",
  "positions": [
    {"partition": 2, "offset": 0},
    {"partition": 1, "offset": 0}
  ]
}
```

Partition values depend on the configured partition count and labels; the example positions are illustrative, not a routing contract.

### Native query

```bash
curl --fail-with-body --silent --show-error --get \
  http://127.0.0.1:3100/v1/records \
  --data-urlencode 'selector={service="checkout",level="error"}' \
  --data-urlencode 'contains=timed out' \
  --data-urlencode 'direction=backward' \
  --data-urlencode 'limit=100'
```

Selectors support equality matchers only. `{service="checkout"}` is valid; regex, negative matchers, parsers, pipelines, and aggregation expressions are not.

Optional `start` and `end` parameters are Unix timestamps in nanoseconds. Results are ordered by `(timestamp_ns, partition, offset)` and capped at 500 records. Individual log lines are capped at 64 KiB, keeping the query working set bounded independently of the partition count.

### Loki JSON ingestion and range query

EmberLog accepts Loki's JSON push shape. Protobuf and Snappy payloads are not supported.

```bash
curl --fail-with-body --silent --show-error \
  -H 'content-type: application/json' \
  -X POST http://127.0.0.1:3100/loki/api/v1/push \
  --data-binary @- <<'JSON'
{
  "streams": [
    {
      "stream": {"service": "worker", "region": "us-east"},
      "values": [
        ["1784457600000000000", "job started"],
        ["1784457601000000000", "job completed"]
      ]
    }
  ]
}
JSON

curl --fail-with-body --silent --show-error --get \
  http://127.0.0.1:3100/loki/api/v1/query_range \
  --data-urlencode 'query={service="worker"}' \
  --data-urlencode 'direction=forward' \
  --data-urlencode 'limit=100'
```

The query response uses Loki's streams result envelope, allowing simple Loki clients to inspect the stored streams.

### Live tail

`GET /v1/tail` is a server-sent events stream of newly committed records:

```bash
curl --no-buffer --get http://127.0.0.1:3100/v1/tail \
  --data-urlencode 'selector={service="checkout"}'
```

The tail buffer is bounded. A client that falls behind can miss live events and should use a range query to catch up.

## CLI

All client commands default to `http://127.0.0.1:3100`; override it with `--url`.

| Command | Purpose |
| --- | --- |
| `emberlog serve [server flags]` | Recover a data directory and serve HTTP traffic |
| `emberlog push --label service=demo --label level=info "message"` | Append one native record |
| `emberlog query --selector '{service="demo"}' --limit 100` | Run an equality-selector range query |
| `emberlog tail --selector '{service="demo"}'` | Follow committed matching records |
| `emberlog load --records 10000 --batch-size 100 --concurrency 4 --streams 16` | Run the bundled HTTP load generator |

`push` also accepts `--timestamp-ns`. `query` accepts `--start-ns`, `--end-ns`, `--contains`, and `--direction forward|backward`.

Run `emberlog <command> --help` for the complete argument reference.

## Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/records` | Native batch ingestion with durable positions |
| `GET` | `/v1/records` | Equality-selector and time-range query |
| `POST` | `/loki/api/v1/push` | Loki-compatible JSON stream ingestion |
| `GET` | `/loki/api/v1/query_range` | Loki-shaped range-query response |
| `GET` | `/v1/tail` | Server-sent events for newly committed records |
| `GET` | `/v1/partitions` | Per-partition offsets, segments, queues, and health |
| `GET` | `/healthz` | Process liveness |
| `GET` | `/readyz` | Storage readiness |
| `GET` | `/metrics` | Prometheus exposition format |

## Guarantees and limits

- Ordering and offsets are per partition; there is no global offset or total order.
- HTTP success means the request's records passed an `fsync` group-commit boundary.
- One request can span partitions and is not transactionally atomic.
- An ambiguous retry can create duplicates, so clients have at-least-once retry semantics.
- Recovery may expose a complete record whose success response never reached its client.
- The configured partition count is persisted in the data-directory manifest and cannot be changed in place.
- One node provides local durability, not high availability. There is no replication or leader election.
- The default server has no authentication or TLS and binds to loopback. Put an authenticated TLS proxy in front before using it outside a trusted development environment.

The precise decisions are recorded in [ADR 0001: single-node version 0.1](docs/adr/0001-single-node-v01.md) and [ADR 0002: durable acknowledgements](docs/adr/0002-durable-ack.md).

## Crash-recovery demonstration

The destructive-sounding part of this demo is carefully contained: it starts its own EmberLog process with a marked temporary directory and sends `SIGKILL` only to that recorded child PID. It never uses `./data` or a configured production path.

```bash
./scripts/crash-demo.sh
```

The script records every request for which the client observed HTTP success, kills the server during continued ingestion, restarts it on the same temporary WAL, and verifies that every recorded acknowledgement is queryable. Unacknowledged records are allowed to survive, which is required by EmberLog's at-least-once semantics.

## Configuration

Server settings are available as `serve` flags and environment variables:

| Environment variable | Default | Meaning |
| --- | ---: | --- |
| `EMBERLOG_BIND` | `127.0.0.1:3100` | HTTP listen address |
| `EMBERLOG_DATA_DIR` | `./data` | Manifest and partition WAL directory |
| `EMBERLOG_PARTITIONS` | `4` | Fixed partition count, maximum 256 |
| `EMBERLOG_SEGMENT_BYTES` | `16777216` | Rotation target for each WAL segment |
| `EMBERLOG_QUEUE_CAPACITY` | `128` | Commands buffered per partition writer |
| `EMBERLOG_BATCH_RECORDS` | `512` | Maximum records in one group commit |
| `EMBERLOG_BATCH_DELAY_MS` | `2` | Maximum group-commit collection delay |
| `EMBERLOG_MAX_BODY_BYTES` | `2097152` | Maximum accepted request body |
| `EMBERLOG_TAIL_CAPACITY` | `4096` | Committed records buffered for live subscribers |
| `RUST_LOG` | implementation default | `tracing_subscriber` filter |

Do not change `EMBERLOG_PARTITIONS` for an existing data directory. EmberLog will reject a manifest mismatch instead of silently rerouting streams.

## Metrics

The isolated Prometheus registry exports `emberlog_`-prefixed series, including:

- ingest and query requests by outcome;
- records durably committed and WAL bytes written;
- `fsync` duration histogram;
- per-partition queue depth and next offset;
- backpressure rejections;
- recovery tail bytes truncated;
- active live-tail subscribers and the number of records skipped by lagging clients.

```bash
curl --fail --silent http://127.0.0.1:3100/metrics
```

## Performance work

This repository does not publish made-up or cross-system benchmark claims. Use the bundled release-mode load generator to measure the exact machine and filesystem being evaluated:

```bash
cargo build --release --locked
./target/release/emberlog serve --data-dir "$(mktemp -d)"

# In another terminal:
./target/release/emberlog load \
  --records 100000 \
  --batch-size 100 \
  --concurrency 8 \
  --streams 64
```

For a reproducible report, record the command, commit SHA, CPU, memory, operating system, filesystem, storage device, payload size, stream cardinality, and partition count. Report throughput plus p50, p95, and p99 durable-ack latency; include multiple trials and their spread. The `emberlog_wal_fsync_duration_seconds` histogram helps distinguish storage latency from HTTP and scheduling overhead.

## Architecture

```mermaid
flowchart LR
    client["Loki, HTTP, or CLI client"] --> api["Axum API"]
    api --> router["Validate and partition"]
    router --> queues["Bounded per-partition queues"]
    queues --> writers["Dedicated WAL writers"]
    writers --> segments["CRC32 segmented WAL"]
    segments --> recovery["Strict startup recovery"]
    segments --> query["Bounded parallel scans"]
    writers --> metrics["Metrics and SSE tail"]
```

See [the architecture document](docs/ARCHITECTURE.md) for the WAL frame layout, concurrency model, recovery invariants, and failure boundaries.

## Development

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```

The crate forbids unsafe Rust. CI runs formatting, Clippy, tests, a release build, and a container build.

## License

EmberLog is available under the [MIT License](LICENSE).
