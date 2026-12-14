# High-cardinality labels and offset replay

The two studies below use release builds on the same Apple M4 Max with 36 GiB of RAM, local APFS, macOS 27.2.1 and loopback networking. The candidate uses the Rust inputs at `0d54d9d`. The reports include their SHA-256. Each result describes the specific local workload.

## Unique request IDs

[Raw measurements and executable hashes](cardinality.json) · [Runner](../../scripts/benchmark_cardinality.py) · [Index design](../ARCHITECTURE.md#time-and-label-indexes)

With 64 service names and a different request ID on every record, the old page budget overflowed after roughly one block. A query for an absent service decoded every frame. The new index moves only overflowing fields into a bounded filter. The scanner also buffers contiguous reads within candidate blocks. The timings include both changes.

Both release binaries opened private copies of the **same closed 100,000-record WAL**. The runner checks the expected labels, timestamps, lines and order and compares entire records across builds, including ingestion timestamps and positions. There were 1,001 tied timestamps at the beginning, four partitions, 16 MiB segments and 128-byte lines. Each entry below is the median of five run medians, each with 15 timed HTTP reads following one warmup. Frame counts are decoded frames per read. Operating system caching and prefetching affect physical I/O.

| Selector | Prior frames | New frames | Prior median | New median |
| --- | ---: | ---: | ---: | ---: |
| Missing service | 100,000 | 0 | 101.516 ms | 0.108 ms |
| Latest ten for service load-7 | 2,720 | 2,438 | 3.134 ms | 1.154 ms |
| One request ID at the midpoint | 100,000 | 3,072 | 101.478 ms | 1.411 ms |

The runner also makes one control pass with a constant request ID. Both binaries read zero frames for a missing service and 167 frames for load-7. Changing a label changes partition routing. Comparing a unique-ID run directly with the constant-ID run cannot isolate the index effect.

### Append cost

Eight persistent HTTP clients each send one record per request, with 2,000 requests across all clients per window. Each client waits for the fsync acknowledgement before sending another request. The mixed window schedules one absent-service read every 200 ms, skipping missed ticks. The control window has no searches. Both start on fresh copies of the same seed. Build order and window order alternate across five trials. Latencies include the local Python client through response decoding. Only searches entirely between the first and last write acknowledgements count toward mixed read latency.

| Measurement | Prior | New |
| --- | ---: | ---: |
| Median mixed search | 135.564 ms | 0.277 ms |
| Median mixed append p99 | 31.14 ms | 37.20 ms |
| Mixed p99 range | 28.53–33.05 ms | 32.41–46.76 ms |
| Median write-only append p99 | 40.68 ms | 61.47 ms |
| Write-only p99 range | 31.50–159.23 ms | 32.23–220.03 ms |

**Mixed append p99 rose 19.5%.** The current build misses the 10% target. Write-only windows also vary substantially. The index can copy an extra 8 KiB filter during publication of an active page, and APFS sync cost varies. These measurements cannot attribute the p99 change to one cause. The earlier [writer study](writer-latency.md) used a different generator, history size and query.

An initial exploratory run paused 200 ms after each completed read, so the faster reader issued more requests. The reported run uses scheduled starts. It also includes the buffered candidate reads. The comparison uses the saved previous release from the `3ba1072` checkout. To reproduce with a freshly built baseline, run from the repository root with that revision available locally.

```bash
mkdir -p target/replay-baseline
git archive 3ba1072 Cargo.toml Cargo.lock rust-toolchain.toml src | tar -x -C target/replay-baseline
cargo build --locked --release --features cluster --manifest-path target/replay-baseline/Cargo.toml
cargo build --locked --release --features cluster
python3 -B scripts/benchmark_cardinality.py \
  --baseline target/replay-baseline/target/release/emberlog > target/cardinality.json
```

## Replaying one synthetic stream

[Client timings and CPU samples](replay-clients.json) · [Runner](../../scripts/benchmark_replay.py) · [Market data generator](../../scripts/market_replay.py)

Both servers were already running and preloaded with identical canonical JSON events in receipt order. EmberLog used a constant label set to route the entire stream to one of four partitions. JetStream used one file-backed stream, one subject and one replica. The harness verifies every payload and every position after each timed pass. The digest of the ordered events is in the report.

Each cell is the median of 21 passes after a warmup. Trial order rotates. The same Python 3.13.2 process decodes every event, using `http.client` for EmberLog and [nats-py 2.17.0](https://pypi.org/project/nats-py/2.17.0/) for [NATS Server 2.15.3](https://github.com/nats-io/nats-server/releases/tag/v2.15.3).

| Client path | Full 2,048 events | Last 1,047 from offset 1,001 | Python CPU for full pass |
| --- | ---: | ---: | ---: |
| EmberLog HTTP pages | 8.73 ms | 5.13 ms | 5.04 ms |
| JetStream pull consumer | 84.21 ms | 42.52 ms | 36.87 ms |
| JetStream push consumer | 9.42 ms | 5.28 ms | 8.09 ms |

EmberLog and JetStream pull requested up to 128 rows per round trip. The JetStream pull timer starts after consumer creation. Push uses continuous callback delivery and includes subscription creation because delivery can start before the call returns. Both JetStream consumers use no acknowledgements and start at stream sequence `offset + 1`. The timed paths include protocol parsing and JSON decoding. Connection setup, publishing, teardown, book updates and checkpoint syncs are excluded.

**Client mode materially changed the result.** The push and HTTP medians are close. Pull used much more Python CPU in this run. The comparison describes end-to-end reads through these clients. It cannot establish a ranking of storage engines, write durability, replicated throughput or production capacity.

To reproduce, put the pinned [server binary](https://github.com/nats-io/nats-server/releases/tag/v2.15.3) on the path or pass `--nats-server /path/to/nats-server`. The optional client lives outside the Rust dependency graph.

```bash
cargo build --locked --release --features cluster
python3 -m venv target/replay-client
target/replay-client/bin/python -m pip install nats-py==2.17.0
target/replay-client/bin/python -B scripts/benchmark_replay.py > target/replay-clients.json
```
