# Indexed queries at one million and ten million records

At ten million records the previous scanner decoded **7,216,624 frames** to return the latest ten records from a single service. The new scanner decoded **196**. The complete ordered records matched across both builds. Indexing also added startup work, and the first write measurements exceeded the proposed 10% latency limit in two workloads.

[Raw scale results](indexed-apple-m4-max.json) · [Index design](../ARCHITECTURE.md#time-and-label-indexes) · [Reproduce](#reproduce)

## Reading the same WAL

Each latency is the median of five timed HTTP reads on a warmed server. The baseline already prunes segments by timestamp. Both versions use the default 16 MiB segments.

| History | Query | Baseline frames | Indexed frames | Baseline ms | Indexed ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1M | Latest ten | 68,992 | 384 | 71.833 | 0.631 |
| 1M | Ten records in a time window | 206,590 | 512 | 207.898 | 0.710 |
| 1M | Latest ten from one service | 741,462 | 184 | 750.059 | 0.348 |
| 1M | Absent service | 1,000,000 | 0 | 1,024.222 | 0.127 |
| 10M | Latest ten | 100,662 | 310 | 105.379 | 0.501 |
| 10M | Ten records in a time window | 205,956 | 512 | 209.980 | 0.858 |
| 10M | Latest ten from one service | 7,216,624 | 196 | 7,400.765 | 0.376 |
| 10M | Absent service | 10,000,000 | 0 | 10,349.973 | 0.126 |

**Why the label query changed so much.** The selected stream lives in one partition. The other three never found ten matches, so their timestamp cutoffs never advanced. The new index can rule out entire pages by label before opening a segment. For the absent service every page was ruled out. This still requires inspecting metadata.

**Why ten million can look faster than one million.** At one million records, the last block in two partitions held only eight records each. Each needed one additional block. At ten million, all four final blocks already held ten or more records. Block fill and event order affect scan work.

## Cost to readers and writers during ingestion

The reader requested the latest ten across all streams. Each row reports the median of three per-window statistics. Each window includes 2,000 durable single-record appends.

| Initial history | Build | Read p50 / p95 (ms) | Mixed append p99 (ms) | Mixed records/s | Write-only p99 (ms) | Write-only records/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1M | Baseline | 122.30 / 139.94 | 33.85 | 388 | 33.17 | 389 |
| 1M | Indexed | 4.35 / 59.76 | 38.91 | 356 | 31.92 | 415 |
| 10M | Baseline | 163.63 / 184.61 | 34.01 | 395 | 32.89 | 409 |
| 10M | Indexed | 3.17 / 13.44 | 35.04 | 384 | 110.00 | 357 |

At one million records mixed append p99 rose 14.9%, with one indexed window reaching 150.57 ms. At ten million, mixed append p99 rose 3.0%, but the three indexed write-only p99 values were 32.92, 186.39 and 110.00 ms. The median increased by 234.5% over baseline. The windows ran consecutively on each build, so host activity and run order may affect the comparison.

**Startup.** From process launch to readiness, the baseline and indexed builds took 1.11 and 1.37 seconds at one million records, then 10.56 and 11.49 seconds at ten million. These are single observations, including recovery, validation, metadata construction and startup. The index is rebuilt in memory and adds no persistent sidecar files.

## Did the write regressions repeat?

The two workloads that exceeded the 10% target were repeated in five pairs. Each build recovered a separate copy of the same seed. Both processes stayed open. Only one received requests at a time. The order reversed after each pair, and the runner checked that each pair started from identical partition offsets.

| Workload | Baseline p99 (ms) | Indexed p99 (ms) | Change | Baseline syncs above 51.2 ms | Indexed syncs above 51.2 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1M with reads](paired-1m-mixed.json) | 44.86 | 51.13 | +14.0% | 10 of 6,756 | 20 of 6,794 |
| [10M writes only](paired-10m-writes.json) | 36.81 | 38.04 | +3.3% | 12 of 6,789 | 20 of 6,784 |

**The 1M mixed workload still missed the target.** Its median per-window p99 rose 14.0%, even though the indexed build had a lower p99 in three of five individual pairs. At 10M the large write-only increase did not repeat. The table uses the same ratio of medians as the initial comparison.

Slow group syncs occurred on both builds. The 51.2 ms boundary comes from an existing Prometheus histogram bucket. A sync may cover many requests, and the counters cannot attribute an individual request's latency to a sync. The results justify measuring queue wait, index updates, sync and publication separately before drawing a conclusion about write cost.

To repeat the alternating comparisons, run each command separately.

```bash
python3 scripts/benchmark_scale.py --compare d2d494d --history 1000000 \
    --paired-writes mixed --trials 5 > paired-1m.json
python3 scripts/benchmark_scale.py --compare d2d494d --history 10000000 \
    --paired-writes write_only --trials 5 > paired-10m.json
```

## Reproduce

From this branch with Python 3.8+, Git, tar, Rust 1.91.1 and roughly 10 GiB free for temporary WALs and release builds, run the following command. The baseline commit must be available in the local repository. Only build trusted revisions.

```bash
python3 scripts/benchmark_scale.py --compare d2d494d > results.json
```

For a faster functional run on the current checkout, use `python3 scripts/benchmark_scale.py --history 100000 --reads 2 --trials 1 --requests 400`. CI enforces scan counts and output correctness without latency thresholds.

## How to read the numbers

- **Builds.** [The runner](../../scripts/benchmark_scale.py) compares segment pruning at `d2d494d` with the indexed Rust sources at `3c60653`. Both binaries use the same compiler, locked dependencies and release settings. The JSON identifies the indexed build as `current` and fingerprints each set of Rust sources.
- **Data.** Each history starts from a single ordered WAL written by the baseline through serial batches of 1,000 HTTP records. The recorded runs used prebuilt seeds and binaries with the same measurement functions. The CLI builds and seeds them automatically. Every record advances event time by one nanosecond. The 64 streams rotate in order, with four partitions, 128-byte ASCII lines and the default 16 MiB segments. Both builds recover private copies of the same seed. The baseline runs first at one million records and second at ten million.
- **Reads.** One persistent loopback HTTP connection issues `GET /v1/records?direction=backward&limit=10`. The time window covers ten records in the middle of the history. The service query uses `{service="load-7"}`, and the negative lookup uses `{service="missing"}`. One warm-up precedes five timed requests per case on a single recovered process. Timing includes JSON decoding and checking the expected timestamps, lines and labels. Each complete ordered response must also equal the other build's response, including partition, offset and ingestion time. Digests can differ between independent runs because the ingestion clock changes.
- **Writes.** After the frozen queries, each server runs three pairs of mixed and write-only windows, reversing their order in the second pair. Each window adds 2,000 single-record requests with up to eight in flight. History grows by 12,000 records per server. The client validates HTTP 201 responses, durable positions and partition growth. During mixed windows one reader requests the unfiltered latest ten every 200 ms, counting reads that begin after the first commit and finish before the last. Endpoint probes add some load outside the read timer. The write table reports medians of the three per-window statistics.
- **Scope.** Read counts measure decoded frames, including nonmatches. Filesystem caching affects physical reads. These warm results describe a low-cardinality, time-ordered workload on a shared Apple M4 Max with 36 GiB of memory and APFS storage. Highly overlapping timestamps, substring filters and saturated label pages can still require full scans. The small sample supports a comparison of scan work and typical latency. It cannot establish a production service level.
