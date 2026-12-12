# Where the single-node writer spends time

**The 10% append p99 target remains open.** On the million-record mixed workload, a writer that wakes on new commands recorded 37.89 ms versus 39.35 ms for the prior indexed build. In a separate comparison against the original segment-only build it recorded 40.75 ms versus 34.80 ms, up 17.1%. Both results matter. A lower median in one comparison does not establish that the original regression is resolved.

[All 90 measured windows](writer-windows.jsonl) · [Original index study](indexed-queries.md) · [Runner](../../scripts/benchmark_scale.py)

## Controlled comparisons

Each row is a separate set of five alternating pairs. Times are medians of five per-window client p99 values. The control always used a 2 ms collection window. The candidate used 2 ms unless specified. The control labelled *segment* is commit `d2d494d`, and *indexed* is `4aabc86`.

| Candidate | Control | Control p99 (ms) | Candidate p99 (ms) | Change |
| --- | --- | ---: | ---: | ---: |
| Wake on enqueue | Segment | 34.80 | 40.75 | +17.1% |
| Wake on enqueue | Indexed | 39.35 | 37.89 | −3.7% |
| Count queue time toward collection | Segment | 37.14 | 42.39 | +14.1% |
| Count queue time toward collection | Indexed | 43.19 | 40.23 | −6.9% |
| Buffer adjacent frames | Segment | 34.03 | 39.74 | +16.8% |
| Buffer adjacent frames | Indexed | 34.04 | 38.10 | +11.9% |
| 4 ms window, exploratory | Segment | 33.00 | 32.36 | −1.9% |
| 4 ms window | Indexed | 38.12 | 33.08 | −13.2% |
| 4 ms window, repeat | Segment | 33.05 | 50.49 | +52.8% |

The exploratory 4 ms report fingerprinted two extra Rust files that matched the discarded buffering experiment byte for byte. They were outside the module tree. The repeat used a clean source tree and the same executable. The raw report retains both fingerprints. Use the repeat when checking the committed source hash.

## Decisions

- **Keep the wakeup and measurements.** A waiting partition thread now registers a channel waker, parks for the remaining collection time and wakes when a request arrives. This removes 100 µs polling sleeps. The collection window still starts at dequeue. The timer is a scheduling target and the thread can wake late.
- **Discard the shorter collection window.** Counting queue residence reduced mean collection time from 2.46 to 0.22 ms in the segment comparisons. Smaller groups increased median syncs per 2,000 requests from 1,348 to 1,612. Throughput and p99 did not improve together.
- **Discard extra frame buffering.** A bounded 64 KiB buffer coalesced adjacent writes, but both comparisons exceeded the target. The final writer retains direct frame writes and a single sync per group, plus any syncs needed for rotation.
- **Keep the 2 ms default.** The 4 ms measurements were inconsistent. The clean repeat included a 123.80 ms p99 window. Changing a global setting on that evidence would also charge lightly loaded writers extra collection time.

## What the timings can tell us

The five histograms record one observation per successful partition group. In the wakeup comparison against the segment build, the candidate had the following group-weighted means across all five windows.

| Stage | Mean (ms) | Groups over 51.2 ms |
| --- | ---: | ---: |
| First command waiting in the queue | 7.656 | 17 |
| Collecting additional commands | 2.459 | 0 |
| Encoding, WAL writes, rotation and index updates | 3.793 | 16 |
| Synchronizing the active file | 10.854 | 22 |
| Publishing the snapshot, metrics and tail events | 0.005 | 0 |

The 51.2 ms threshold is an existing Prometheus histogram boundary. Slow samples occurred during queueing, append and sync. Publication had no samples above the threshold. These aggregates do not identify which stage delayed a particular HTTP request. A single sync can cover several requests, and queue timing samples only the first command. Adding stage means or percentiles cannot reconstruct client p99. The next diagnostic is to correlate slow requests with their partition group and storage timings on a dedicated host.

## Reproduce

Run from a checkout containing both revisions. Use the pinned toolchain, Git, tar and Python 3.8+. For the original segment control and the retained writer, use this command.

```bash
python3 scripts/benchmark_scale.py --compare d2d494d --history 1000000 \
  --paired-writes mixed --trials 5 --requests 2000 > results.json
```

Use `--compare 4aabc86` for the indexed control or add `--candidate-delay-ms 4` for the tuning trial. To repeat the discarded implementations, run from `b9b6f55` for the shortened window or `71ec566` for buffering. The wakeup and timing candidate used `3850560`. Each recorded build is identified by the hash of its Rust sources, manifest, toolchain and lockfile.

The recorded comparisons reused one frozen, baseline-generated WAL and prebuilt release binaries. The CLI builds and seeds them automatically. The client sent 2,000 single-record requests per window with eight in flight. A second client issued the unrestricted latest-ten query every 200 ms. Both loopback servers stayed up, and only one received traffic at a time. Each pair started with equal partition offsets. The order reversed every pair. All 180,000 measured appends were acknowledged and reconciled to offset growth. Each set starts with one million records, 64 streams, four partitions and 16 MiB segments on an Apple M4 Max with APFS. The JSON Lines file has one metadata row followed by ten measurement rows per comparison. All timings here apply to `serve` only.
