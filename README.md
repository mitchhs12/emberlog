# EmberLog

**A Rust log broker for durable capture, indexed search and reproducible replay.** By default, `serve` acknowledges writes after local sync. An experimental `cluster` command replicates each batch through Raft. Both modes have executable failure demonstrations.

A writer can finish a disk sync just before the process dies. If the reply never reaches the client, the record can still be there. EmberLog deliberately allows this outcome. The [crash demo](#crash-recovery-demonstration) checks exactly what the client observed, and the [acknowledgement decision](docs/adr/0002-durable-ack.md) explains why retries can create duplicates.

| Evidence | Result |
| --- | --- |
| [Order book replay](docs/REPLAY.md) | Rebuilt **2,048 synthetic updates across eight instruments** from a checkpoint after leader loss. All 3 voters restarted and a full replay produced the same SHA-256. |
| [Concurrent histories](docs/REPLAY.md#concurrent-history-checker) | An offline checker matched **145 acknowledged batches** to recovered positions across three local runs. Three writes with uncertain outcomes also committed. |
| [Unique request IDs](docs/benchmarks/replay.md) | On the same 100,000-record WAL, a missing service went from 100,000 decoded frames to **zero**. Mixed append p99 increased from 31.14 to 37.20 ms. |
| [Snapshot recovery](docs/benchmarks/replication-lifecycle.json) | **336 records verified** across a 3 → 5 → 3 voter change. A replica at index 7 installed snapshot 13 after the leader purged through index 11. |
| [Replicated failover](docs/CLUSTER.md) | **96 of 96** acknowledged records survived leader loss and full restart in each of the three- and five-voter demos. A minority declined both writes and data reads. |
| [Forced restart](scripts/crash-demo.sh) | Recovered **40 of 40 acknowledged records** across four partitions in a local run, including rotated segments. |
| [Release workload](docs/benchmarks/README.md) | Historical ingestion baseline, **36,240 records/s** median across five local runs at 100 records per request on APFS. |
| [Latest ten from one service](docs/benchmarks/indexed-queries.md) | At **10 million records**, the indexed scanner decoded **196 frames** versus 7,216,624 with segment pruning alone. Both builds returned identical records on the same time-ordered WAL. |
| [Recovery evidence](docs/recovery-evidence.md) | **2,577 WAL file states** tested, including every byte boundary of a final frame and every payload bit in two committed frames. |
| [Network partition](src/cluster/partition_test.rs) | Two voters made progress while the original leader was isolated. After healing, the old leader discarded its conflicting suffix and all three agreed on the committed records. |

## Replay a delayed market update

```bash
cargo build --release --locked --features cluster
python3 -B scripts/market_replay.py --html target/replay.html
```

Open `target/replay.html`. At 39 ms the feed shows 22 lots at the 10,005-tick ask. A later reconstruction shows four. Switch the wait from **0.1 ms** to **2.1 ms** to include the delayed update. The demo uses synthetic data, forces a leader change between pages, and compares the recovered book with an independent calculation.

![Recorded order book with the delayed ask highlighted](docs/market-replay.png)

[Replay API and recovery experiment](docs/REPLAY.md) · [Index measurements and JetStream client comparison](docs/benchmarks/replay.md)

## Watch a live cluster

```bash
cargo build --release --locked --features cluster
python3 scripts/dashboard_demo.py
```

Open the printed URL to watch three local voters handle synthetic traffic. The [console](docs/DASHBOARD.md) charts ingestion and append latency, streams committed logs, and shows partition storage, replication lag and snapshot progress. Choose **Recovery** to step through a recorded leader failure. On an existing server, open `/dashboard`.

![EmberLog dashboard showing a live three-voter synthetic workload](docs/console.png)

## Replicated failover

```bash
cargo build --release --locked --features cluster
python3 scripts/cluster_demo.py
# Also exercise five voters and two failed voters
python3 scripts/cluster_demo.py --voters 5
```

By default, the script starts three loopback processes, kills the elected leader and checks that the new leader can read the original records and accept more writes. It then takes away the majority, restores the voters and restarts the whole group. Each run checks exact record content, timestamps, partition offsets and ordering.

For the full membership and snapshot experiment, install OpenSSL and run the following command.

```bash
python3 -B scripts/replication_demo.py
```

The [replication demo](scripts/replication_demo.py) admits two learners, rejects promotion while one is offline, expands the voter set, and forces a replica to recover from a snapshot. It then changes back to three voters and restarts all five processes. The [recorded result](docs/benchmarks/replication-lifecycle.json) is from a single machine. Peers can communicate across hosts using mutual TLS. Physical host failure has not been tested. See the [cluster guide](docs/CLUSTER.md) and [storage decision](docs/adr/0004-replication-lifecycle.md).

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

## What happens to a single-node write?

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
| [Index time ranges and labels](docs/ARCHITECTURE.md#time-and-label-indexes) | Each 128-frame block has timestamp bounds. Label postings narrow the candidates. The scanner checks each candidate against the original filters. |

## Reading the latest ten records

A query for one service used to spend most of its time reading partitions with no matches. The in-memory index can now rule out those blocks before opening the files. Each row below is the median of five local HTTP requests over the same warm, time-ordered history of ten million records, with four partitions, 64 streams and 16 MiB segments.

| Query | Segment pruning | Indexed |
| --- | ---: | ---: |
| Latest ten across all streams | 105.379 ms | 0.501 ms |
| Latest ten from one service | 7,400.765 ms | 0.376 ms |
| Service absent from the WAL | 10,349.973 ms | 0.126 ms |

With concurrent writes, median latest-ten latency fell from 163.63 to 3.17 ms. Rebuilding the index added startup work. **Write latency remains an open question.** With one million records and concurrent reads, median append p99 rose 14% in the five-pair follow-up, exceeding the 10% target. The [writer timing study](docs/benchmarks/writer-latency.md) compares the subsequent changes and explains why the default remains 2 ms. See the [indexed query results](docs/benchmarks/indexed-queries.md) for the original workloads.

Try a short local run or reproduce the [full comparison](docs/benchmarks/indexed-queries.md#reproduce).

```bash
python3 scripts/benchmark_scale.py --history 100000 --trials 1 --requests 400 --reads 3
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

EmberLog offers native HTTP ingestion, equality selectors, time ranges, live server-sent events, Prometheus metrics and a subset of the Loki JSON API. It binds to loopback by default. The default client API has no authentication or TLS. The separate Raft peer listener supports mutual TLS.

The default [single-node design](docs/adr/0001-single-node-v01.md) fixes the partition count for the lifetime of the data directory. Offsets and ordering are local to a partition. The default server has no replication, automatic retention, global ordering or cross-partition transaction. The experimental command uses separate directories and a different acknowledgement contract.

[CLI, Docker, API and configuration](docs/USAGE.md) · [Storage architecture](docs/ARCHITECTURE.md) · [HTTP tests](tests/http_api.rs) · [MIT licence](LICENSE)

## Development

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```
