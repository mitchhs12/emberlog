# Replicating EmberLog on loopback

The optional `cluster` command runs three or five fixed OpenRaft voters. Each process owns a redb journal and reconstructs four indexed WAL partitions from committed entries. Use a trusted local machine. The RPCs have no authentication or TLS, and this mode refuses non-loopback addresses.

[Consistency and storage decision](adr/0003-replicated-mode.md) · [Demo source](../scripts/cluster_demo.py) · [Partition test](../src/cluster/partition_test.rs) · [Local results](benchmarks/raft-recovery.json)

## Run the failure demonstration

With the pinned toolchain and Python 3.8+ installed, run these commands from the repository root.

```bash
cargo build --locked --release --features cluster
python3 scripts/cluster_demo.py
python3 scripts/cluster_demo.py --voters 5
```

The script uses temporary directories and OS-assigned loopback ports. It kills only its own child processes. The three-voter case covers these transitions. The five-voter run removes the leader and one other voter together, then removes one more to test loss of quorum.

| Event | Expected result |
| --- | --- |
| Three voters agree on a leader | A follower declines a write. The leader acknowledges 32 records across four partitions. |
| Leader receives SIGKILL | Two surviving voters elect a higher-term leader, which serves the original records and commits 32 more. |
| One voter remains | A write and a data read each return HTTP 503 or time out. No new record becomes visible. |
| Majority restored | Another 32 records commit. The original leader returns and catches up. |
| All processes are killed and restarted | All voters recover equal partition offsets. The leader returns all 96 acknowledged records with unchanged payloads, positions and ingestion timestamps. |

The script checks complete records through the active leader. It checks convergence of applied indexes and offsets on followers. The [five recorded runs](benchmarks/raft-recovery.json) include four three-voter groups and one five-voter group. Every group returned HTTP 503 for minority data reads and writes and recovered all 96 acknowledged records. The in-process transport test creates a conflicting uncommitted suffix with all three Raft cores running.

```bash
cargo test --locked --features cluster isolated_leader_loses_its_uncommitted_suffix_after_healing
```

The test drops all peer messages to and from the original leader. It deliberately submits a proposal below the HTTP layer on the isolated voter. The majority commits a different entry at the next user offset. After reconnection the test reads all three local projections and requires exactly the two committed records.

## Run a group by hand

Generate a fresh group ID once and copy it into the environment of all three terminals. Keep the ID, ordered addresses and per-voter directories for restarts.

```bash
python3 -c 'import secrets; print(secrets.token_hex(16))'
```

In each terminal, set `GROUP` to that same value. Run one command per terminal with `ID` set to 1, 2 and 3 respectively. On subsequent starts omit `--init`. Never recreate a missing voter journal with the same identity.

```bash
ID=1
./target/release/emberlog cluster --init --node-id "$ID" \
  --cluster-id "$GROUP" --data-dir "data/cluster-$ID" \
  --members 127.0.0.1:4101,127.0.0.1:4102,127.0.0.1:4103
```

Discover the leader. The numeric ID is its one-based position in the member list. For example, leader 2 is on port 4102.

```bash
curl -fsS http://127.0.0.1:4101/cluster/status
```

Set `LEADER` to the reported ID before issuing requests. During elections, retry discovery against a live voter. Do not automatically retry an ambiguous write unless duplicates are acceptable.

```bash
URL="http://127.0.0.1:410${LEADER}"
curl -i "$URL/v1/records" -H 'Content-Type: application/json' \
  -d '{"records":[{"labels":{"service":"checkout"},"line":"order received"}]}'
curl -fsS "$URL/v1/records?direction=backward&limit=10"
```

| Interface | Contract |
| --- | --- |
| `POST /v1/records` | Native JSON validation and positions. A successful response is HTTP 201 with `"durability":"quorum"`. |
| `GET /v1/records` | Native filters, order and limit, after a leader read barrier. |
| `GET /cluster/status` | Local voter ID, role, term, last known leader, applied index and next offsets. A local leader role alone does not prove quorum. |

This mode limits the number of in-flight proposals to 32 and query scans to four. A saturated endpoint returns 429. Quorum operations time out after four seconds. Loki, live tail, Prometheus and the standalone load generator's `fsync` acknowledgement check belong to `serve`. The single-node performance measurements do not characterize this experimental mode.

Keep each voter directory private. Its journal and projection grow with retained history. Recovery replays the committed log. There is no online voter replacement, automatic membership change, snapshot transfer or log compaction. One host running all three voters demonstrates process failover, with no protection against loss of that host.
