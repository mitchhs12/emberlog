# Recovery and query consistency

The broker promises that a write acknowledged by HTTP 201 survives a **process crash with the same storage**. If the connection breaks before the response arrives, the client cannot tell whether its records reached disk. A retry may create duplicates. The [acknowledgement decision](adr/0002-durable-ack.md) describes that boundary.

## File faults

The [WAL fault tests](../tests/wal_faults.rs) create ordinary files in a temporary directory and reopen them through the production recovery path. On the recorded run, these two tests exercised **2,577 file states**. These counts describe mutations of three small frames. Process termination is a separate experiment.

| Fixture | States | Required outcome |
| --- | ---: | --- |
| Retain 0 through 163 bytes of a final, unacknowledged frame after 128 synced records | 164 | Recover the exact prefix and truncate only the partial tail. A complete frame survives. The next append uses the first unoccupied offset. |
| Retain 0 through 156 bytes of a 157-byte frame in a closed segment | 157 | Refuse recovery and leave the damaged file unchanged. |
| Flip each individual bit of a 141-byte payload in a closed segment and again in the active segment | 2,256 | Report checksum corruption at the right file and byte position without repairing the damaged frame. |

The counts follow the actual encoded frame lengths. The tests include every byte of the incomplete header and payload. They exclude bit flips in framing fields from the checksum experiment because the CRC covers only the payload.

## Publication and recovery

The [broker scenarios](../tests/query_order.rs) exercise the boundary between appends, published snapshots and live subscribers.

- A query racing one partition's 128-record batch must see a complete prefix before or after the commit. An eight-slot subscriber held idle through 1,536 writes must report exactly 1,528 skipped events and resume at the correct offset.
- Blocking the creation of the next segment makes a two-record batch fail after one complete frame was written. The failed write must not advance the published query result or emit tail events. Recovery may find the complete unacknowledged frame. The next append must continue from the recovered offset.
- A global sort of actual committed records checks both query directions, cross-partition ties and late arrivals before and after restart.

The [index tests](../tests/indexed_queries.rs) compare records with a full sort under both low and high label cardinality. They retain a 127-record snapshot across growth and rotation, then check that view, the current view and a reopened view independently.

## Reproduce

```bash
cargo test --release --locked --test wal_faults -- --nocapture
cargo test --release --locked --test indexed_queries --test query_order
cargo build --release --locked
EMBERLOG_BIN=./target/release/emberlog ./scripts/crash-demo.sh
```

The [crash demo](../scripts/crash-demo.sh) stops its own loopback server with SIGKILL while a client writes eight streams. After restart, it checks every observed HTTP 201 against the ID and payload returned by a fresh query and requires coverage of all four partitions.

The file tests do not simulate a full disk, device failure or power loss. The broker has no cross-partition atomicity or replica failover guarantee.
