# Running replicated EmberLog

The experimental `cluster` command uses one Raft group to order batches across four indexed partitions. Start with three or five voters. A stable three-voter group needs two votes, and a five-voter group needs three. A successful native write returns HTTP 201 with `"durability":"quorum"` after quorum commitment and leader application.

[Storage and membership decision](adr/0004-replication-lifecycle.md) · [Dashboard](DASHBOARD.md) · [Recorded results](benchmarks/replication-lifecycle.json)

## Try it locally

Run from the repository root with the pinned Rust toolchain, Python 3.8+ and OpenSSL on the path. Each demo creates private temporary storage and only stops its own processes.

```bash
cargo build --release --locked --features cluster
python3 scripts/dashboard_demo.py
```

Open the printed address, then press Ctrl-C to finish the dashboard session. To exercise the failure scenarios separately, run the following commands.

```bash
python3 scripts/cluster_demo.py
python3 scripts/cluster_demo.py --voters 5
python3 -B scripts/replication_demo.py
python3 -B scripts/dashboard_smoke.py
```

| Scenario | Observed on one machine |
| --- | --- |
| Kill the leader in a three-voter group or the leader and one other voter in a five-voter group | A higher-term leader accepted new writes. After restarting all processes, both groups returned all 96 acknowledged records with their original positions and timestamps. |
| Stop one more voter | The remaining minority returned 503 for both a write and a data read. |
| Connect over mutual TLS | The peer listener rejected clients without a certificate and a CA-signed certificate for an unknown ID. The client routes were absent on the peer listener. |
| Change membership | The leader refused premature promotion and promotion of a stopped learner. The voter set changed from 1, 2, 3 to all five, then to 1, 2, 5. A demoted learner was retired and readmitted. |
| Compact while voter 5 is offline | The leader purged through index 11 while the voter was at 7. The voter installed snapshot 13 and caught up with the suffix. All processes restarted with 76 records per partition. A final write brought the count to 84 per partition, or 336 records. |

The [partition test](../src/cluster/partition_test.rs) separately isolates a running leader by dropping RPCs in both directions. It submits a conflicting proposal below the HTTP layer and checks that all three read views agree after healing. The [snapshot tests](../src/cluster/machine/tests.rs) cover interrupted installation, corrupted images, purge ordering, pinned readers and restart cleanup.

## Bootstrap and restart

`--members` is a **fixed, ordered address catalog** shared by all nodes. IDs are one-based positions. Reserve future learner addresses at creation, up to nine entries in total. `--initial-voters 3` selects the first three for bootstrap. Omit this flag only when the entire catalog is the initial set of three or five. Voter 1 bootstraps a pristine group.

For a trusted loopback experiment, generate a fresh group ID once with `python3 -c 'import secrets; print(secrets.token_hex(16))'`. Set `GROUP` to that same value in each terminal. Set `ID` to 1, 2 or 3 and run one process per terminal.

```bash
./target/release/emberlog cluster --init --node-id "$ID" \
  --cluster-id "$GROUP" --data-dir "data/cluster-$ID" \
  --members 127.0.0.1:4101,127.0.0.1:4102,127.0.0.1:4103
```

Use `--init` only on the first start of a node in an empty directory. Omit it on every restart. Keep the same node ID, group ID, ordered catalog, bootstrap count and TLS mode. Never initialize a blank replacement under an existing identity. A retired node retains its original journal.

## Place peers on separate hosts

Non-loopback peer addresses require a dedicated mutually authenticated TLS listener. The client API, dashboard and administrative routes stay on loopback. Use fixed IP addresses in the catalog. Each leaf certificate must have both `clientAuth` and `serverAuth` usage, a subject alternative name for its advertised IP, and exactly one catalog identity such as `DNS:node-1.emberlog`. Use a dedicated cluster CA. Protect private keys and keep the CA signing key off the nodes. The [TLS demo](../scripts/replication_demo.py) creates short-lived test certificates.

The example below uses a private five-address catalog with three initial voters. On each host, provide the configured files and set `ID` to its catalog position and `GROUP` to the shared cluster ID. Start IDs 1–3 first. Start IDs 4 and 5 before admitting them as learners.

```bash
PEERS=10.80.0.1:4100,10.80.0.2:4100,10.80.0.3:4100,10.80.0.4:4100,10.80.0.5:4100
./target/release/emberlog cluster --init --node-id "$ID" \
  --cluster-id "$GROUP" --members "$PEERS" --initial-voters 3 \
  --data-dir "data/cluster-$ID" --client-bind 127.0.0.1:3100 \
  --tls-ca secrets/ca.pem --tls-cert "secrets/$ID.pem" --tls-key "secrets/$ID.key" \
  --admin-token-file secrets/admin
```

The peer bind address defaults to the catalog entry. Use `--peer-bind` for a different local listener if needed. Every peer must still reach the advertised address. The TLS verifier checks the certificate chain, advertised IP and recipient ID. Incoming RPCs must match the sender's verified identity. The cluster ID prevents accidental group mix-ups and is not a secret.

The optional [Linux namespace exercise](../scripts/peer_namespaces.py) runs the same scenario using five separate network namespaces on a disposable runner with Python 3.12+, OpenSSL, iproute2 and unprivileged user namespaces. Its isolated invocation is in the script header. The recorded macOS tests used loopback. Neither path establishes resilience to physical host loss.

## Change the voter set

Administration is disabled unless `--admin-token-file` is supplied. Use a file containing a randomly generated token of 32–256 printable, non-space ASCII characters, readable only by the operator and broker. For example, create `secrets/admin` once with `openssl rand -hex 32` under a private directory and restrictive umask. Make the credential available on each prospective leader. Keep it out of shell history and source control.

Fetch `GET /cluster/status` locally and target the current leader. For the TLS example, run the following commands on the leader host. The shell function feeds the credential to curl through standard input.

```bash
URL=http://127.0.0.1:3100
curl -fsS "$URL/cluster/status"
emberlog_admin() {
  printf 'Authorization: Bearer %s\n' "$(cat secrets/admin)" |
    curl -fsS -H @- -H 'Content-Type: application/json' \
      --data "$2" "$URL/cluster/$1"
}
emberlog_admin learners '{"id":4}'
emberlog_admin learners '{"id":5}'
curl -fsS "$URL/cluster/status"
emberlog_admin membership '{"voters":[1,2,3,4,5]}'
```

Check `voters`, `learners`, `joint` and `peers` after each change. A promoted learner must match the applied index. Before starting joint consensus, the leader requests fresh responses from all new voters and a majority of the proposed set. This is a preflight check. Actual commitment still requires both old and new majorities. If interrupted in a joint configuration, discover the leader and submit the same intended final set.

To shrink, submit a complete set such as `emberlog_admin membership '{"voters":[1,2,5]}'`. The other nodes become learners. Once the configuration is stable, `emberlog_admin retire '{"id":3}'` stops replication to that learner. Retirement does not revoke a certificate. An unknown ID returns 400, invalid credentials return 401 and conflicting changes return 409. A 503 or timeout requires checking the current state before retrying.

## Snapshots and disk use

| Setting | Default | Meaning |
| --- | ---: | --- |
| `--snapshot-logs` | 4,096 | New Raft entries before requesting another snapshot. Each batch is one entry. |
| `--retain-logs` | 128 | Covered entries to keep for incremental catch-up. Must be smaller than the snapshot interval. |

Use `emberlog_admin snapshot '{}'` for an on-demand checkpoint. HTTP 202 means the request was accepted. Watch `snapshot` and `purged` in the status response or the console. A checkpoint can already be current.

A node keeps its journal in `raft.redb` and its selected image in `raft-snapshots/`. A lagging replica receives a file-backed snapshot in 128 KiB chunks when it can no longer catch up from retained entries. Each checkpoint includes all user records. **Compaction removes redundant journal entries. Total record storage still grows with history.** Allow space for the journal, the active and staged images, and old and new query projections during installation.

Back up stopped nodes consistently before upgrading. Keep each journal and its selected snapshot together. Do not downgrade a compacted journal to the previous full-log implementation. Existing three- and five-node loopback groups retain their identity when started with the original settings. Switching an existing group to a different catalog or TLS mode requires a new group and an explicit migration. There is no in-place import of single-node data.

## Client contract

| Interface | Behavior |
| --- | --- |
| `POST /v1/records` | Native JSON validation and positions. An ambiguous retry can duplicate an entry. |
| `GET /v1/records` | Leader read barrier, then native matching and ordering. Search cursors can resume on a new leader. |
| `GET /v1/replay` | Leader read barrier, then [committed partition replay](REPLAY.md) by offset. |
| `GET /v1/tail` | Committed server-sent events. Leadership changes, stale quorum contact and shutdown close the stream. |
| `GET /cluster/status` | Local Raft role, voting configuration, peer progress, journal boundaries and partition offsets. |
| `GET /dashboard` | [Read-only console](DASHBOARD.md). Use the leader to see log content and remote progress. |

The cluster caps in-flight proposals at 32 and scans at four. Saturation returns 429. Client write and quorum checks have a four-second deadline. Local diagnostic status alone cannot authorize a read. The client API does not authenticate data requests. Loki, the Prometheus exporter and the standalone load generator's `fsync` acknowledgement check belong to `serve`. Single-node latency measurements do not represent replicated performance.
