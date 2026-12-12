# Latest-10 queries as history grows

This historical experiment isolates segment pruning. The [indexed query benchmark](indexed-queries.md) covers the next implementation at one million and ten million records.

On a warm local WAL with 100,000 time-ordered records, the scanner skipped **28 of 32 segments**. It decoded **9,216 frames per query**, down 90.8% from the original 100,000. Without a time filter, median HTTP read latency fell from **104.76 to 9.88 ms**. During ingestion it fell from **110.06 to 19.49 ms**. Append latency varied enough across runs that the 10% regression limit remains unresolved.

[Raw results](latest-10-apple-m4-max.json) · [First run console values](latest-10-first-run.csv) · [Reproduce](#reproduce) · [Ingestion baseline](README.md)

## Latest-10 reads

Each latency pair gives p50 and p95 in milliseconds. Frame counts are per read. Mixed counts vary with the commits visible at the start of each query.

| Initial records | Build | Frames, no writes | Read p50 / p95 | Frames during writes | Read p50 / p95 during writes |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10,000 | Original | 10,000 | 10.46 / 10.96 | 10,964 | 20.75 / 32.72 |
| 10,000 | Pruning | 10,000 | 10.52 / 10.98 | 9,695 | 18.41 / 25.70 |
| 10,000 | Pruning + snapshot reuse | 10,000 | 10.48 / 11.22 | 9,574 | 18.84 / 34.02 |
| 100,000 | Original | 100,000 | 104.76 / 106.84 | 100,944 | 110.06 / 123.96 |
| 100,000 | Pruning | 9,216 | 10.03 / 10.59 | 10,192 | 18.51 / 30.15 |
| 100,000 | Pruning + snapshot reuse | 9,216 | 9.88 / 10.22 | 10,188 | 19.49 / 31.72 |

In all five 100k pairs, the combined build lowered read p50 with and without ingestion. Mixed read p95 fell in three of five pairs. With only 25–29 reads per mixed trial, p95 is sensitive to individual stalls. At 10k the initial WAL has just one segment per partition. Every build reads all four. During ingestion some partitions rotate, so the mixed workload can skip a segment even at this smaller history size.

For the 100k seed, giving the original scanner the start timestamp of the last ten records brought its p50 to 9.63 ms. The unrestricted optimized query read the same number of frames without needing that timestamp from the caller.

## Durable appends

Each request carries one record. The range spans the five per-trial p99 values in the mixed workload.

| Initial records | Build | Mixed p99 (ms) | Mixed p99 range (ms) | Mixed records/s | Write-only p99 (ms) | Write-only records/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Original | 34.74 | 33.84–88.69 | 379 | 33.95 | 392 |
| 10,000 | Pruning | 33.93 | 32.07–35.84 | 399 | 52.53 | 349 |
| 10,000 | Pruning + snapshot reuse | 37.24 | 33.08–44.80 | 393 | 36.03 | 378 |
| 100,000 | Original | 33.83 | 33.00–37.88 | 394 | 36.45 | 359 |
| 100,000 | Pruning | 34.04 | 33.40–41.58 | 389 | 33.98 | 387 |
| 100,000 | Pruning + snapshot reuse | 35.19 | 33.08–48.48 | 389 | 35.39 | 389 |

The combined build's mixed append p99 rose **4.0%** at 100k and **7.2%** at 10k in the complete JSON report. The write-only control also varied. At 100k the original build's per-run write-only p99 ranged from 33.98 to 129.90 ms.

An earlier five-trial run finished timing but lost its JSON when temporary directory cleanup failed. The [30 console rows](latest-10-first-run.csv) preserve the rounded measurements available from that run. At 100k, original and combined mixed read p50 were 110.32 and 21.64 ms. Mixed append p99 rose from 33.83 to 38.91 ms (**15.0%**), exceeding the proposed 10% limit. One 10k combined trial reached 166.35 ms. The runner now writes results before cleanup.

Both runs support segment pruning for this workload. Reusing the snapshot removes two metadata clones per partition commit, but these data do not demonstrate a consistent improvement to append latency. Keep that change separate when evaluating the write path. A follow-up should measure time in sync and snapshot preparation alongside client p99 on a quieter host.

## Reproduce

To reproduce these exact builds, run from a checkout of `d2d494d` with Python 3.8+, Git, tar and the pinned Rust toolchain. The comparison needs the two earlier commits in the local Git history. The runner builds each revision with locked dependencies in release mode, without switching the checkout. Only compare trusted revisions.

```bash
python3 scripts/benchmark_queries.py --compare 223f704 --compare 2ed753f \
    --trials 5 --requests 2000 --reads 25 > results.json
```

Omit both `--compare` options to measure the current checkout alone. For a short functional run, use `--trials 1 --requests 400 --reads 3`. CI checks the 100k scan reduction and concurrent workload without imposing timing thresholds.

| Build in the report | What changed |
| --- | --- |
| `223f704` | Original append-order scan with counters for scanned frames and scanned or skipped segments |
| `2ed753f` | Same counters, plus direction-aware traversal and a tighter time range as the heap fills |
| `current` | Rust sources at `62398cb`. Reuse one post-sync snapshot for publication and metrics instead of cloning all segment metadata three times per batch. |

The [runner](../../scripts/benchmark_queries.py) records source fingerprints in the [raw JSON](latest-10-apple-m4-max.json). At each history size, it runs all three builds five times, reversing their order every other trial. The tables report the median of each per-trial statistic unless a range is shown. Latency percentiles use nearest rank within each trial.

## What the client measures

The server and load client share an Apple M4 Max with 36 GiB memory and an internal APFS SSD. All requests use loopback HTTP. Four partitions use **1 MiB segments** to force rotation at modest data sizes. The default is 16 MiB. The 128-byte lines exclude labels and framing. Recovery and warm-up populate the filesystem cache before timing.

1. **Seed once per history size.** Append 10,000 or 100,000 records in serial batches of 1,000. The 64 streams rotate deterministically and event timestamps increase by one nanosecond per record. Every trial starts from a copy of the same closed WAL and verifies the recovered offsets.
2. **Read without writers.** A single persistent connection requests `GET /v1/records?direction=backward&limit=10`. Warm both the unrestricted request and a second query whose inclusive start is the tenth result's timestamp. Time 25 reads of each kind. Check every ordered record against the warm response and verify the ten expected timestamps. The restricted query provides a diagnostic for how much work a known time window can avoid.
3. **Read during ingestion.** Issue the unrestricted request every 200 ms with at most one read in flight. The Rust client sends 2,000 single-record POSTs with up to eight in flight, adding 2,000 records to the initial history. Count reads after the first commit and before the last. Require ten distinct ordered keys and at least one newly appended record. The timestamps of incoming writes come from the load client clock.
4. **Write alone.** Repeat the same POST workload from a fresh copy of the seed without the reader. Both workloads require HTTP 201, a durable position per record, all four partitions advancing and total offset growth matching the acknowledged count.

Read timings include HTTP, JSON decoding and response validation. Scan counts divide changes in Prometheus counters by completed queries. They measure decoded frames, including nonmatches. Physical disk reads depend on the filesystem cache. Metrics and offset requests are outside read timings but add some load during the mixed run. Append p99 covers request construction through acknowledgement validation, including the wait for sync.

## What this establishes

The [WAL tests](../../src/wal.rs) compare the original and optimized scans on the same committed snapshot. The [broker test](../../tests/query_order.rs) compares complete records against an independent global sort before and after recovery. They cover both directions, late arrivals, timestamp ties, inclusive bounds, sparse matches and empty results. Sequential live requests can observe different writes, so equality comparisons use frozen data.

The [scanner](../ARCHITECTURE.md#queries-and-live-tail) still visits every segment's metadata. The number of frames read depends on segment size, fill level, timestamp overlap and how quickly each partition finds ten matches. A rare selector or heavily disordered history can still force a full scan. The experiment measures one warm local machine with a paced reader. It does not establish production capacity.
