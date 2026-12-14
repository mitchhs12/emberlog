# Durable HTTP ingestion on one host

For high-cardinality labels, mixed append p99 and a local comparison with JetStream, see [Replay and request IDs](replay.md). For earlier mixed write experiments, see [Writer latency](writer-latency.md). For read performance, see [Indexed queries at one million and ten million records](indexed-queries.md). The [earlier study](latest-10.md) isolates segment pruning at smaller history sizes.

The question is how much batching changes the number of records a client can confirm while holding the number of requests in flight constant. Each request waits for every participating writer to sync. This experiment measures client-observed service time on a single host. It does not establish a production capacity or a maximum sustainable rate. The recorded results use the Rust sources at `75a5b86`, before the query and snapshot changes.

[Raw trial results](apple-m4-max.json) · [Runner](../../scripts/benchmark.py) · [Rust client](../../src/main.rs) · [Acknowledgement contract](../adr/0002-durable-ack.md)

## Reproduce

Run the following command from the repository root on macOS or Linux with Python 3.8+ and the pinned Rust toolchain. It builds the release binary from the locked dependencies. Python uses only the standard library. Each server binds to an OS-assigned loopback port and writes to a disposable directory under the repository root.

```bash
python3 scripts/benchmark.py --trials 5 --requests 2000 > results.json
```

For a quick functional check, use `--trials 1 --requests 100`. The shorter run is useful for exercising the runner and the offset checks. Its latency percentiles are sensitive to small sample size.

## Test conditions

| Parameter | Value |
| --- | --- |
| Host | Apple M4 Max, 14 logical CPUs, 36 GiB memory, macOS 27.2.1 arm64 |
| Storage | Internal solid-state drive, APFS, on the same machine as the load client |
| Build | Rust 1.91.1, locked release build, thin LTO, one codegen unit |
| Source identity | The JSON report fingerprints the Rust sources, manifest, lockfile and toolchain file using SHA-256. The runner records this fingerprint before the first trial. |
| Server | Four partitions, 128 queued commands per writer, 512-record collection target, 2 ms collection window, 16 MiB segments |
| Client | Closed-loop HTTP, up to eight concurrent requests. The next request starts as soon as a slot is free. |
| Data | 64 deterministic label sets, 128 ASCII bytes per line excluding labels, timestamps and JSON framing |
| Warm-up | 100 requests with the same batch size on each fresh server. The timed client opens its own connection pool. |
| Measurement | 2,000 HTTP requests per trial, either one or 100 records per request. Five pairs alternate the order of the two workloads. |
| Verification | Each reply must be HTTP 201 with the expected accepted count, position count and durability marker. Per-partition offset growth must match the acknowledged total and every partition must advance. |

## Results

Each percentile uses the nearest rank among the 2,000 client request durations in that run. Timing starts before building a request and ends after decoding and checking its response. Throughput divides the confirmed record count by elapsed wall time for the measured requests, including overlap. Startup, warm-up, partition inspections and shutdown are outside the timed interval.

| Pair | Records/request | Records/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 378 | 21.14 | 30.94 | 35.01 |
| 1 | 100 | 38,240 | 20.88 | 26.94 | 31.68 |
| 2 | 100 | 36,240 | 21.79 | 29.87 | 34.08 |
| 2 | 1 | 364 | 21.25 | 34.08 | 41.80 |
| 3 | 1 | 357 | 20.33 | 38.83 | 51.65 |
| 3 | 100 | 29,802 | 22.68 | 35.02 | 46.73 |
| 4 | 100 | 36,803 | 21.64 | 25.84 | 29.91 |
| 4 | 1 | 349 | 20.11 | 30.10 | 53.89 |
| 5 | 1 | 362 | 21.08 | 35.86 | 45.38 |
| 5 | 100 | 33,506 | 22.15 | 34.26 | 49.65 |

For 100 records per request, throughput ranged from **29,802 to 38,240 records/s**, with a median of **36,240**. Per-run p99 ranged from **29.91 to 49.65 ms**. Single-record throughput ranged from **349 to 378 records/s**, with a median of **362**. Across both workloads, the client confirmed **1,010,000 measured records** in 20,000 requests.

The two runs in each pair keep the request count constant, so the batched run writes 100 times as many records. Batching changes partition fan-out and disk volume as well as the work per request. The roughly similar request rates suggest a benefit from amortising request overhead. These measurements cannot isolate which hardware or software component limited throughput.

The [project summary](../../README.md#measured-ingestion) reports the median of each per-run statistic separately. Its p99 is the median of five p99 values. A client waiting to fill a batch would also pay that waiting time. The test uses synthetic data on a shared development machine, with no concurrent query workload or network hop between hosts.
