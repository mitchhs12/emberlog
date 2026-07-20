# ADR 0001: Keep version 0.1 single-node with fixed partitions

- Status: Accepted
- Date: 2026-07-19

## Context

EmberLog explores the parts of log infrastructure where Rust is especially useful: bounded concurrency, append-only storage, crash recovery, and predictable overload behavior. Replication would also require a consensus protocol, membership changes, snapshot transfer, split-brain prevention, and a substantially larger fault-testing matrix.

Adding those concerns to version 0.1 would obscure the storage and durability invariants the project is intended to demonstrate. Calling a partially implemented consensus layer “replication” would also create a misleading reliability claim.

## Decision

Version 0.1 runs as one EmberLog process with a fixed partition count.

- A canonicalized label set is mapped to one partition with a stable hash.
- Each partition owns an independent segmented write-ahead log and offset sequence.
- The partition count is chosen before data is written and must not be changed for that data directory.
- Ordering is guaranteed only within one partition.
- Recovery targets process crashes on the same host and storage volume.
- EmberLog does not implement replication, leader election, consumer groups, or the Kafka wire protocol.

## Consequences

The design can provide a small, inspectable correctness surface. Partition writers can own their mutable state without distributed coordination, and crash tests can validate durability deterministically.

The node is unavailable while its process or host is down. A lost disk means lost data, and adding nodes does not increase availability. Operators must treat the configured partition count as part of the on-disk format.

A future replicated design requires a separate ADR, an explicit consistency model, and an on-disk migration plan. It must not silently reinterpret existing single-node guarantees.

## Alternatives considered

### Implement Raft in version 0.1

Rejected because a credible implementation requires much more than leader election. Log matching, snapshots, membership changes, and adversarial failure tests would dominate the project.

### Run independent nodes behind a load balancer

Rejected because it would shard availability rather than replicate data. Requests routed to a different node would observe different logs.

### Use one unpartitioned WAL

Rejected because fixed partitions make ordering boundaries explicit and permit concurrent writers while retaining a tractable recovery model.
