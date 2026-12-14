# EmberLog architecture

This document describes the default single-node `serve` command. For the isolated Raft experiment, see the [cluster guide](CLUSTER.md) and [replicated storage decision](adr/0004-replication-lifecycle.md).

## Goals

- Preserve every successfully acknowledged record across a process crash when the same data directory remains available.
- Maintain deterministic ordering and monotonically increasing offsets within each partition.
- Keep ingestion queues and query responses bounded under load.
- Recover an incomplete final write without hiding earlier corruption.
- Offer a useful subset of Loki's JSON push and range-query APIs.
- Make the important behavior observable through metrics and structured logs.

## Non-goals

The single-node server does not implement replication, leader election, consumer groups, retention, authentication, the Kafka protocol, protobuf Loki ingestion, or full LogQL.

## Data path

```mermaid
flowchart LR
    client["HTTP or EmberLog CLI"] --> api["Axum API"]
    api --> validate["Validate and canonicalize"]
    validate --> route["Stable stream partitioning"]
    route --> queue["Bounded partition queue"]
    queue --> writer["Single-owner writer"]
    writer --> wal["Checksummed segmented WAL"]
    wal --> sync["Group commit and sync_data"]
    sync --> ack["Durable response"]
    sync --> scan["Bounded range scan"]
    scan --> query["JSON query response"]
    sync --> live["SSE live tail"]
```

The native `POST /v1/records` endpoint accepts labeled records directly. `POST /loki/api/v1/push` translates Loki's JSON stream representation into the same internal pending-record model. The label set determines the partition, so records in one stream retain partition order.

A single request can touch several partitions. A successful response waits for every participating partition to report a successful group commit. Once writers receive their work, a failure can leave only part of the request durable. Retrying that request can create duplicates.

## Concurrency and backpressure

Each partition owns a bounded command queue and a dedicated OS writer thread. The writer is the sole owner of the active WAL state, which avoids sharing a mutable file or holding an asynchronous lock during disk I/O.

The broker reserves one slot in every target queue before dispatch. If a later queue is full, it drops all earlier reservations and rejects the request. The [two-partition admission test](../src/broker.rs) checks that a retry can start at offset zero on both partitions.

The queue capacity, group size target and collection window are configurable. A writer takes whole commands, so the final command can push a group past the record target. After dequeuing the first command, the writer parks until another command arrives or the collection deadline expires. The channel registers its wakeup before the thread parks. Scheduling can delay wakeup, and the collection window does not bound disk latency. Request body size, line size, label count, records per request, query limit and live-tail fan-out are also bounded.

“Bounded” applies to request processing, queues, live-tail buffering, and response size. Stored history lives on disk and is not loaded wholesale into memory.

## Partition and ordering model

Labels are represented in sorted order before hashing, so map insertion order cannot change routing. The resulting stable hash selects one of the configured partitions.

Every partition has an independent offset sequence beginning at zero. An offset is meaningful only together with its partition number. There is no global ordering across partitions. Changing the partition count for an existing data directory would change routing and is unsupported.

## WAL format

Each partition is stored below:

```text
<data-dir>/partition-NNNN/segment-OOOOOOOOOOOOOOOOOOOO.wal
```

`O` is the first offset represented by the segment. A frame contains a 16-byte little-endian header followed by a JSON payload:

| Field | Size | Meaning |
| --- | ---: | --- |
| Magic | 4 bytes | `EMBR` |
| Version | 2 bytes | On-disk record version |
| Flags | 2 bytes | Reserved; currently zero |
| Payload length | 4 bytes | Length of the following JSON payload |
| CRC32 | 4 bytes | Checksum of the JSON payload |
| Payload | bounded | Serialized stored record |

The frame decoder validates the length before allocating memory. Stored records include their version, partition, offset, source timestamp, ingestion timestamp, labels, and line.

The active segment rotates before an append would cross the configured segment size, except that one oversized frame can occupy a segment. Creating a new segment syncs both the file and its parent directory before it can receive acknowledged data.

## Durable acknowledgement

Writers may collect multiple commands into one group. They encode and append the group's frames, call `sync_data` on the active file, and only then notify waiting requests. Consequently, a successful response means its records crossed EmberLog's filesystem durability boundary.

This is a process-crash guarantee for a surviving data directory, not replication or a promise about every storage device and kernel failure mode. See [ADR 0002](adr/0002-durable-ack.md).

## Recovery

On startup, each partition discovers segments in base-offset order and scans every committed frame. Recovery validates:

- contiguous segment base offsets;
- supported frame and record versions;
- frame magic and flags;
- payload bounds and CRC32;
- record partition and monotonically increasing offset.

Only an incomplete header or payload at the end of the final segment is treated as a torn append and truncated. A checksum mismatch, malformed payload, offset gap, or corruption in an older segment fails startup rather than silently discarding data.

Recovery rebuilds the in-memory index as each validated frame passes through the existing recovery loop. It retains offsets, time bounds and label postings. A restart requires a complete scan of the WAL. No index file needs its own durability or repair protocol.

## Queries and live tail

`GET /v1/records` supports equality label selectors, timestamp bounds, an optional line substring, direction, and a bounded limit. `GET /loki/api/v1/query_range` exposes the corresponding Loki-shaped range API. This is deliberately not full LogQL: regex matchers, parsers, aggregations, and pipelines are unsupported.

Up to four queries can execute at once. A query snapshots each partition's committed segment boundaries, then visits the partitions sequentially on a blocking worker. Writers can continue appending. Each reader stops at the captured byte length, even if the active file grows. The snapshots are taken separately, so two live requests can see different commits.

For a latest-10 query, the [WAL scanner](../src/wal.rs) visits segments and blocks in reverse append order, reading frames forward within each candidate block. Once a partition has ten matches, any segment or block whose maximum timestamp is strictly below the tenth timestamp cannot contribute a result. Earliest-first queries start at the other end and skip regions whose minimum timestamp exceeds the current cutoff. Both directions also apply the caller's inclusive time range.

Timestamp order can differ from append order. The scanner checks every remaining segment's bounds and keeps ties eligible. The broker merges partial results by `(timestamp_ns, partition, offset)`, reversing the entire order for backward queries and trimming to the limit after each partition. A record outside its own partition's top ten already has ten better matches, so it cannot enter the global top ten.

`GET /v1/tail` streams committed matching records as server-sent events. A slow consumer can lag beyond the bounded broadcast buffer; the server does not let one tail connection block durable ingestion.

### Time and label indexes

The [index](../src/wal/index.rs) divides each segment into blocks of up to 128 frames. Each block records its start and end byte positions and the smallest and largest event timestamps. The scanner can seek directly to the first frame of a candidate block. Out-of-order timestamps never justify stopping a scan early.

One index page covers up to 64 blocks. A hash of each label name and value maps to a 64-bit mask of the blocks that contain it. For `{service="api",zone="west"}` the scanner intersects the two masks. Both labels must appear in a candidate block, but they might belong to different records. Hash collisions can also add candidates. The scanner checks every decoded record against the original query, including line filters.

A page retains exact candidate masks for up to 128 label pairs across 32 field names. When a new pair exceeds the term budget, the field with the most pairs moves into a shared 8 KiB Bloom filter allocated on demand. All its old masks move with it. That field stays in the filter for the lifetime of the page. Additional names beyond the field budget go directly into the filter. This keeps frequently repeated labels useful even alongside a unique request ID.

The filter transposes 64 block filters into 1,024 words of 64 bits. Insertion ORs a block mask into three words chosen by the pair hash. Lookup intersects those three words. Saturation can increase false positives. Every match still requires a decoded record. Total memory grows with retained history and an active page copy can include its filter. See the [high-cardinality measurements](benchmarks/replay.md).

### Pagination and replay

[Native pagination](REPLAY.md) carries the last complete ordering key and each partition’s exclusive offset boundary. The scanner excludes positions outside those boundaries before heap admission. It keeps equal timestamps eligible until it checks the full key. One extra match determines whether to return another cursor. Pages can revisit overlapping blocks, especially with many ties.

Offset replay binary-searches the sealed segment table and seeks directly to the containing indexed block. It decodes at most 127 preceding frames, then checks each partition and offset through the requested end. The replay and search paths share the read concurrency limit, committed view and CRC checks.

### Snapshot publication

After sync, the writer publishes two shared references per partition. One holds the sealed segments and the other holds the current segment. A reader can retain both while ingestion continues. The first append after publication copies the active metadata, the list of page references and at most one page. The sealed table changes only on rotation. The standalone Rust `WalWriter::snapshot()` method still materializes an owned segment list.

Queries validate the frames they read. Corruption in a skipped block may go unnoticed until another query reads it or recovery validates the WAL. The WAL format is unchanged. Ordinary unpaginated searches retain their original response shape. Rust callers should obtain `SegmentMeta` from a writer snapshot because its index is private.

## Operational endpoints

- `GET /healthz` reports process liveness.
- `GET /readyz` reports whether the broker can serve traffic.
- `GET /v1/partitions` exposes per-partition offsets, segment counts, queue depth, and health.
- `GET /metrics` exposes Prometheus metrics.
- `GET /dashboard` serves the [embedded console](DASHBOARD.md).

The default single-node listener uses loopback and has no client authentication or TLS. Keep it off untrusted networks.

## Failure boundaries

| Event | Expected behavior |
| --- | --- |
| Process receives graceful shutdown | Stop accepting work, drain writers, sync, and exit |
| Process is killed after HTTP success | Acknowledged records are recovered |
| Process is killed before HTTP success | A complete record may or may not be recovered |
| Final frame is incomplete | Truncate that incomplete tail during recovery |
| Checksum or middle-segment corruption | Refuse startup and report the location |
| Client retries an ambiguous response | Duplicate records are possible |
| Host or disk is unavailable | The single node is unavailable; no replica exists |

## Evolution

Recovery time and index memory are the costs to measure before adding persistent indexes or retention. The [Raft experiment](CLUSTER.md) uses the same query engine with a separate replicated journal. It transfers file-backed snapshots, compacts covered Raft entries and supports voter changes within an ordered peer catalog.
