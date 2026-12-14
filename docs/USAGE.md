# Running EmberLog

This guide covers the default server. The experimental [cluster guide](CLUSTER.md) explains how to build a separate three- or five-voter group.

[Project overview](../README.md) · [Crash demo](../README.md#crash-recovery-demonstration) · [Benchmark method](benchmarks/README.md)

## Observability

Use [the console](DASHBOARD.md) at `/dashboard` on the broker listener for throughput, latency, log streaming and storage. In cluster mode, the console also displays Raft progress.

## Quick start

The repository pins Rust 1.91.1. Start a local node on the default loopback address.

```bash
cargo run -- serve
```

Push a record and query it from another terminal.

```bash
cargo run -- push \
  --label service=checkout \
  --label level=info \
  "payment authorized"

cargo run -- query \
  --selector '{service="checkout"}' \
  --limit 100
```

Follow newly committed records in another terminal.

```bash
cargo run -- tail --selector '{service="checkout"}'
```

The guided demonstration builds EmberLog and uses an isolated temporary data directory.

```bash
./scripts/demo.sh
```

### Docker Compose

```bash
docker compose up --build -d
curl --fail http://127.0.0.1:3100/readyz
docker compose logs --follow emberlog
```

Docker Compose publishes the HTTP port on all host interfaces by default. Use it only on a trusted development machine. The Compose service persists WAL segments in the `emberlog-data` named volume. It runs as an unprivileged user with a read-only root filesystem.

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

A successful response identifies the durable position assigned to every input record.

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

The positions above are examples. The configured partition count and labels determine the actual partition numbers.

### Native query

```bash
curl --fail-with-body --silent --show-error --get \
  http://127.0.0.1:3100/v1/records \
  --data-urlencode 'selector={service="checkout",level="error"}' \
  --data-urlencode 'contains=timed out' \
  --data-urlencode 'direction=backward' \
  --data-urlencode 'limit=100'
```

Selectors support equality matchers such as `{service="checkout"}`. Regular expressions, negative matchers, parsers, pipelines and aggregations are unsupported.

Optional `start` and `end` parameters are Unix timestamps in nanoseconds. Results are ordered by `(timestamp_ns, partition, offset)` and capped at 500 records. Individual log lines are capped at 64 KiB, keeping the query working set bounded independently of the partition count.

For complete results across timestamp ties, add `paginate=true` and repeat the filters with each `cursor`. For append order, resume each partition at its next offset using `GET /v1/replay`. The [replay guide](REPLAY.md) covers boundaries, restarts and late writes.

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

The tail buffer is bounded. A client that falls behind can miss live events and can recover from a saved offset using partition replay.

## CLI

All client commands default to `http://127.0.0.1:3100`. Override the address with `--url`.

| Command | Purpose |
| --- | --- |
| `emberlog serve [server flags]` | Recover a data directory and serve HTTP traffic |
| `emberlog push --label service=demo --label level=info "message"` | Append one native record |
| `emberlog query --selector '{service="demo"}' --limit 100` | Run an equality-selector range query |
| `emberlog tail --selector '{service="demo"}'` | Follow committed matching records |
| `emberlog load --records 10000 --batch-size 100 --concurrency 4 --streams 16` | Run the bundled HTTP load generator |

`push` also accepts `--timestamp-ns`. `query` accepts `--start-ns`, `--end-ns`, `--contains`, and `--direction forward|backward`.

`load --line-bytes 128 --json` pads each log line to 128 ASCII bytes and prints a machine-readable result. The size excludes labels and JSON framing. Keep the whole request within the server’s body limit. See the [benchmark guide](benchmarks/README.md) for timing and percentile definitions.

Run `emberlog <command> --help` for the complete argument reference.

## Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/records` | Native batch ingestion with durable positions |
| `GET` | `/v1/records` | Equality-selector and time-range query with optional cursor |
| `GET` | `/v1/replay` | Contiguous partition offsets up to an exclusive end |
| `POST` | `/loki/api/v1/push` | Loki-compatible JSON stream ingestion |
| `GET` | `/loki/api/v1/query_range` | Loki-shaped range-query response |
| `GET` | `/v1/tail` | Server-sent events for newly committed records |
| `GET` | `/v1/partitions` | Per-partition offsets, segments, queues, and health |
| `GET` | `/healthz` | Process liveness |
| `GET` | `/readyz` | Storage readiness |
| `GET` | `/metrics` | Prometheus exposition format |

## Configuration

Configure the server with `serve` flags or these environment variables.

| Environment variable | Default | Meaning |
| --- | ---: | --- |
| `EMBERLOG_BIND` | `127.0.0.1:3100` | HTTP listen address |
| `EMBERLOG_DATA_DIR` | `./data` | Manifest and partition WAL directory |
| `EMBERLOG_PARTITIONS` | `4` | Fixed partition count, maximum 256 |
| `EMBERLOG_SEGMENT_BYTES` | `16777216` | Rotation target for each WAL segment |
| `EMBERLOG_QUEUE_CAPACITY` | `128` | Commands buffered per partition writer |
| `EMBERLOG_BATCH_RECORDS` | `512` | Group commit collection target. The last request can take the batch over the target. |
| `EMBERLOG_BATCH_DELAY_MS` | `2` | Maximum group-commit collection delay |
| `EMBERLOG_MAX_BODY_BYTES` | `2097152` | Maximum accepted request body |
| `EMBERLOG_TAIL_CAPACITY` | `4096` | Committed records buffered for live subscribers |
| `RUST_LOG` | implementation default | `tracing_subscriber` filter |

Do not change `EMBERLOG_PARTITIONS` for an existing data directory. EmberLog will reject a manifest mismatch instead of silently rerouting streams.

## Metrics

The isolated Prometheus registry exports the following `emberlog_`-prefixed series.

- ingest and query requests by outcome
- frames decoded by successful searches and replay requests (`query_frames_scanned_total`), including filtered records and the leading partial block on an offset seek
- segments opened or ruled out by time and label indexes (`query_segments_scanned_total` and `query_segments_skipped_total`)
- records durably committed and WAL bytes written
- `fsync` duration histogram
- per-group timings for the first command's queue wait, command collection, WAL append including indexing and rotation, and publication to readers and tail subscribers. The metric names are `writer_queue_wait_seconds`, `writer_collection_seconds`, `writer_wal_append_seconds` and `writer_publish_seconds`. The [write latency study](benchmarks/writer-latency.md) explains how these differ from client p99.
- per-partition queue depth and next offset
- backpressure rejections
- recovery tail bytes truncated
- active live-tail subscribers and the number of records skipped by lagging clients.

```bash
curl --fail --silent http://127.0.0.1:3100/metrics
```
