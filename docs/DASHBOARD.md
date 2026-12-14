# EmberLog console

The console is a read-only web application embedded in the Rust binary. To watch a three-voter group handling synthetic checkout traffic, run the following commands from the repository root.

```bash
cargo build --locked --release --features cluster
python3 scripts/dashboard_demo.py
```

Open the URL printed by the script. It points to the leader's `/dashboard` page. The demo owns its three temporary processes and data directories. It stops after 15 minutes or on Ctrl-C. Use `--duration 90` for a shorter run. If the leader changes, the script prints the new address.

For a running broker, open `/dashboard` on its existing HTTP listener. The default single-node address is [127.0.0.1:3100/dashboard](http://127.0.0.1:3100/dashboard). In cluster mode use the client listener, keeping the peer listener separate. The browser loads all assets from EmberLog. No frontend build, third-party scripts or external monitoring service are required.

![Console showing live synthetic traffic, latency, storage, and Raft progress](console.png)

## Reading the views

| View | What to do | Interpretation |
| --- | --- | --- |
| Overview | Select a time range, hover over a point or toggle percentile series. Select a partition to inspect recent segment sizes. | Charts cover up to five minutes of local process history. An idle second has zero throughput and no latency sample. |
| Log stream | Search lines or labels, filter level and partition, then select a row for its full message, nanosecond timestamps and offset. | The client combines a recent query with server-sent events and keeps up to 200 records. Pausing disconnects the stream. Resume fetches recent records, so gaps are possible. |
| Replication | Check voter sets, learner status, matched indexes, last replies, quorum contact, snapshot and purge progress. | The leader reports replication progress in Raft entries. A matched index can stay current while an idle peer is disconnected. A reply older than 1.2 seconds is marked stale. |
| Recovery | Play or step through an [archived three-voter run](../src/dashboard/replay.json). | This is a recording of the failure scenario. It never kills a live broker or changes membership. Run the [process demo](../scripts/cluster_demo.py) for a fresh experiment. |

## Measurement boundaries

- **Ingestion** counts records in successful local HTTP appends, including Loki pushes on the single-node server. A follower applying a replicated entry does not count that entry as a client append.
- **Latency** starts after input validation and ends when the broker returns durable positions. It includes the leader's quorum work in cluster mode. It excludes client construction, network transit and response decoding. Each sample represents one successful request regardless of batch size. The console reports nearest-rank p50, p95 and p99 for each completed second, retaining the last 2,048 timings per second. At small sample sizes, p99 can equal the maximum.
- **WAL footprint** sums committed frame bytes in the local query partitions. The filesystem allocation, Raft journal and snapshot images are separate. The partition dialog shows the most recent 48 segments and highlights the active one.
- **Health** is local to the process. A green connection means the browser can reach the status endpoint. A leader must still establish quorum before a data read. During an election, use the new leader's dashboard for records.
- **History** resets on restart. The dashboard polls `GET /dashboard/data` once a second while visible. That endpoint contains counters and topology only. Record content comes separately from `/v1/records` and `/v1/tail`. A stream may fall behind. Use a bounded historical query to reconcile missed records.

Keep the HTTP listener on a trusted interface. Anyone who can access the client API can read log content. The console has no controls for cluster administration. Mutual TLS protects the peer listener. The optional admin token protects membership and snapshot requests.

## Reproduce the stream check

```bash
python3 -B scripts/dashboard_smoke.py
```

After building with the cluster feature, this check opens a live stream against each mode, appends one batch, reconciles all 16 positions against the received events, verifies the counters, and terminates the process with the connection still open.
