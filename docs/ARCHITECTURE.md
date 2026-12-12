# EmberLog architecture

EmberLog is a single-node, fixed-partition log broker. It combines Kafka-inspired append-only partitions and offsets with Loki-inspired labeled streams and HTTP endpoints. Version 0.1 intentionally concentrates on local durability, bounded concurrency, restart recovery, and inspectable failure semantics.

## Goals

- Preserve every successfully acknowledged record across a process crash when the same data directory remains available.
- Maintain deterministic ordering and monotonically increasing offsets within each partition.
- Keep ingestion queues and query responses bounded under load.
- Recover an incomplete final write without hiding earlier corruption.
- Offer a useful subset of Loki's JSON push and range-query APIs.
- Make the important behavior observable through metrics and structured logs.

## Non-goals

EmberLog does not implement replication, leader election, consumer groups, retention, authentication, the Kafka protocol, protobuf Loki ingestion, or full LogQL. It is not a drop-in replacement for Kafka or Loki.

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

The queue capacity, group size target and collection window are configurable. A writer takes whole commands, so the final command can push a group past the record target. The collection window limits how long to wait for more work. It does not bound disk latency. Request body size, line size, label count, records per request, query limit and live-tail fan-out are also bounded.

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

Recovery rebuilds compact per-segment metadata, including offset and timestamp bounds. It does not load every record into memory.

## Queries and live tail

`GET /v1/records` supports equality label selectors, timestamp bounds, an optional line substring, direction, and a bounded limit. `GET /loki/api/v1/query_range` exposes the corresponding Loki-shaped range API. This is deliberately not full LogQL: regex matchers, parsers, aggregations, and pipelines are unsupported.

Up to four queries can execute at once. A query snapshots each partition's committed segment boundaries, then visits the partitions sequentially on a blocking worker. Writers can continue appending. Each reader stops at the captured byte length, even if the active file grows. The snapshots are taken separately, so two live requests can see different commits.

For a latest-10 query, the [WAL scanner](../src/wal.rs) visits the most recently appended segment first. It reads frames forward within a segment and keeps a heap of the ten highest-ranked matches in that partition. Once the heap fills, a segment whose maximum timestamp is strictly below the tenth timestamp cannot contribute a result. Earliest-first queries start at the other end and skip segments whose minimum timestamp exceeds the current cutoff. Both directions also apply the caller's inclusive time range.

Timestamp order can differ from append order. The scanner checks every remaining segment's bounds and keeps ties eligible. The broker merges partial results by `(timestamp_ns, partition, offset)`, reversing the entire order for backward queries and trimming to the limit after each partition. A record outside its own partition's top ten already has ten better matches, so it cannot enter the global top ten.

Overlapping timestamps or rare matches can still require a full scan. Queries validate the frames they read. Corruption in a skipped segment can go unnoticed until another query reads it or recovery validates the whole WAL. Snapshot creation and metadata traversal still scale with the number of segments. Each writer uses one post-sync snapshot for both the offset metric and reader publication before acknowledging a batch.

`GET /v1/tail` streams committed matching records as server-sent events. A slow consumer can lag beyond the bounded broadcast buffer; the server does not let one tail connection block durable ingestion.

## Operational endpoints

- `GET /healthz` reports process liveness.
- `GET /readyz` reports whether the broker can serve traffic.
- `GET /v1/partitions` exposes per-partition offsets, segment counts, queue depth, and health.
- `GET /metrics` exposes Prometheus metrics.

The default bind address is loopback. EmberLog has no authentication or TLS termination and should not be exposed directly to an untrusted network.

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

The next credible storage improvements would be retention for closed segments and a sparse persistent label index. Replication would require a separate consistency design, consensus-backed metadata, snapshot transfer, and a significantly broader fault-injection suite; it is not presented as an incremental toggle.
