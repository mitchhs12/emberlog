# ADR 0002: Acknowledge writes only after an fsync group commit

- Status: Accepted
- Date: 2026-07-19

## Context

An HTTP success response needs a precise durability meaning. Acknowledging when a request enters memory is fast but permits acknowledged data loss after a process crash. Calling `sync_data` for every record provides a clear boundary but wastes opportunities to amortize filesystem latency.

Loki push requests and EmberLog record requests may contain streams that map to different partitions, so a single HTTP request can involve multiple independent logs.

## Decision

Each partition has one bounded command queue and one writer that owns its WAL. The writer may combine queued records into a group commit. It serializes complete frames, writes them to the active segment, calls `sync_data`, and only then resolves the corresponding acknowledgements.

The broker reserves capacity on all participating queues before dispatch. A full queue releases all reservations for that request and returns an overload response. Once dispatched, each writer commits independently. The HTTP request succeeds only after every participating writer reports a successful durable commit.

The wire response calls the boundary `fsync`. Writers use Rust’s `File::sync_data` on the active segment. The guarantee covers process crashes while the data directory remains available. Power loss and storage-device failure are outside this model.

## Consequences

- Successful responses survive a forced process restart in the documented failure model.
- Throughput benefits from sharing one sync across several records.
- Acknowledgement latency is coupled to filesystem latency and the configured group-commit delay.
- A request touching multiple partitions is not atomic. Some partitions may commit before another partition fails.
- A client that retries after a timeout may create duplicates, including when the original record became durable but its response was lost.
- EmberLog therefore offers at-least-once retry semantics, not exactly-once delivery.
- Recovery may expose a complete record for which the client never observed success. This is valid and must not be discarded merely because it was unacknowledged.

The [forced restart demo](../../scripts/crash-demo.sh) tracks successful responses on the client and checks the recovered payloads across all four partitions. The [HTTP tests](../../tests/http_api.rs) separately cover graceful shutdown, restart and live tail delivery.

## Alternatives considered

### Acknowledge after enqueue

Rejected because an ordinary process crash could lose records that EmberLog had reported as successful.

### Sync every individual record

Rejected as the default because it serializes one filesystem durability barrier per record. A group commit preserves the same acknowledgement boundary while amortizing that cost.

### Sync periodically and acknowledge immediately

Rejected because the resulting loss window is easy for clients to misunderstand and conflicts with the meaning of the `fsync` durability response.

### Make a multi-partition request atomic

Deferred. Atomic commit would require a transaction protocol or a coordinator log, increasing both runtime and recovery complexity. The API documents partial success followed by safe at-least-once retry instead.
