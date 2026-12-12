# EmberLog

**A single-node log broker in Rust with a testable promise.** If a client sees HTTP 201, it can read that record after the broker process crashes and restarts with the same storage.

A writer can finish a disk sync just before the process dies. If the reply never reaches the client, the record can still be there. EmberLog deliberately allows this outcome. The [crash demo](#crash-recovery-demonstration) checks exactly what the client observed, and the [acknowledgement decision](docs/adr/0002-durable-ack.md) explains why retries can create duplicates.

| Evidence | Result |
| --- | --- |
| [Forced restart](scripts/crash-demo.sh) | Recovered **40 of 40 acknowledged records** across four partitions in a local run, including rotated segments. |
| [Release workload](docs/benchmarks/README.md) | **36,240 records/s** median across five local runs at 100 records per request. Median per-run request p99 was **34.08 ms**. |
| [Latest 10 of 100,000](docs/benchmarks/latest-10.md) | **90.8% fewer frames decoded** on a time-ordered WAL. Median read latency fell from **104.76 to 9.88 ms** without writers. |
| [Executable tests](.github/workflows/ci.yml) | 26 unit tests, 6 HTTP integration tests and a [query ordering test](tests/query_order.rs) across segment rotation and recovery. |

## Crash-recovery demonstration

With Rust via rustup, Bash, curl and Python 3.8+ installed, run this from the repository root. The toolchain file pins Rust 1.91.1.

```bash
./scripts/crash-demo.sh
```

The script uses a temporary directory and an OS-assigned loopback port. It writes eight streams, records the IDs of HTTP 201 responses, kills only its own server process, then reopens the same write-ahead logs. It checks each acknowledged ID and payload against a fresh HTTP query. A sample run produced the following result.

```text
PASS: recovered 40/40 acknowledged records across all four partitions.
```

The count can vary with scheduling. The test requires at least 40 acknowledgements and coverage of all four partitions. This exercises process failure with surviving storage. Disk loss, power loss and failover are outside that guarantee.

## What happens to a write?

```mermaid
flowchart LR
    request["HTTP batch"] --> route["Group by partition"]
    route --> reserve{"All queues have room?"}
    reserve -->|No| busy["Reject before enqueue"]
    reserve -->|Yes| write["Append checksummed WAL frames"]
    write --> sync["Group sync per partition"]
    sync --> visible["Publish snapshot and live events"]
    visible --> complete["Wait for all writers"]
    complete --> ack["HTTP 201 + positions"]
```

| Engineering decision | Why it matters |
| --- | --- |
| [Reserve all queues first](src/broker.rs) | When the last queue is full, the broker releases the earlier reservations. No fragment of that request enters a writer queue. |
| [One writer per partition](docs/ARCHITECTURE.md#concurrency-and-backpressure) | Writers share a disk sync across multiple records. An I/O failure after admission can still leave a partial write across partitions. |
| [Distinguish interruption from corruption](src/wal.rs) | Recovery trims an incomplete last frame in the active segment. A bad checksum or torn older segment stops recovery. |
| [Use segment timestamps to narrow a query](docs/ARCHITECTURE.md#queries-and-live-tail) | Once a partition has enough matches, the scanner skips segments that cannot improve the result. Out-of-order records and ties remain eligible. |

## Reading the latest ten records

The server can answer `GET /v1/records?direction=backward&limit=10` without knowing the starting timestamp in advance. With 100,000 time-ordered records across four partitions and 1 MiB segments, it skipped 28 of 32 segments. With 10,000 records, there was only one segment per partition and read latency barely changed.

During concurrent single-record writes, median read latency fell from **110.06 to 19.49 ms** at 100,000 records. Median append p99 rose 4% in the complete local run and 15% in an earlier run. The [comparison and raw results](docs/benchmarks/latest-10.md) show how much write latency varied. Sparse matches or overlapping timestamps can still require a full scan.

```bash
python3 scripts/benchmark_queries.py --trials 1 --requests 400 --reads 3
```

## Measured ingestion

The ingestion baseline at `75a5b86` used local HTTP over loopback, an Apple M4 Max, internal APFS SSD, four partitions, 64 streams, 128-byte log lines and eight requests in flight. Each row reports the median of five release-mode trials. Latency covers one entire request including construction and response validation.

| Records per request | Records/s | Request p50 | Request p95 | Request p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 362 | 21.08 ms | 34.08 ms | 45.38 ms |
| 100 | 36,240 | 21.79 ms | 29.87 ms | 34.08 ms |

The client sent roughly 362 requests per second in both cases. A larger batch carried more records through each round trip. Time spent gathering a batch upstream is outside these measurements.

[All ten trials and methodology](docs/benchmarks/README.md) · [Raw results](docs/benchmarks/apple-m4-max.json) · [Load generator](src/main.rs)

```bash
python3 scripts/benchmark.py > results.json
```

## Try it

```bash
# First terminal
cargo run --locked -- serve

# Second terminal
cargo run --locked -- push --label service=checkout "payment authorised"
cargo run --locked -- query --selector '{service="checkout"}'
curl --fail http://127.0.0.1:3100/metrics
```

EmberLog offers native HTTP ingestion, equality selectors, time ranges, live server-sent events, Prometheus metrics and a subset of the Loki JSON API. It binds to loopback by default. The server has no built-in authentication or TLS.

The [single-node design](docs/adr/0001-single-node-v01.md) fixes the partition count for the lifetime of the data directory. Offsets and ordering are local to a partition. There is no replication, automatic retention, global ordering or cross-partition transaction.

[CLI, Docker, API and configuration](docs/USAGE.md) · [Storage architecture](docs/ARCHITECTURE.md) · [HTTP tests](tests/http_api.rs) · [MIT licence](LICENSE)

## Development

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```
