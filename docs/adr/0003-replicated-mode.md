# ADR 0003. Isolate replication behind an opt-in command

**Status** Historical. [ADR 0004](0004-replication-lifecycle.md) supersedes the initial transport, membership and recovery policies. [ADR 0001](0001-single-node-v01.md) still governs the default server. The two commands have different storage formats and acknowledgement contracts.

## Decision

Use one OpenRaft group per cluster, with a fixed ordered list of three or five loopback voters. Each voter runs as a separate OS process and holds its own durable redb journal. All four query partitions belong to that one group. A batch occupies one Raft log entry. This serializes writes across partitions and keeps their order identical on all replicas. It also puts every write through one leader, limiting horizontal write scaling.

The [leader](../../src/cluster/mod.rs) validates a native HTTP batch, resolves missing source timestamps and assigns one ingestion timestamp before proposing it. A preflight quorum check reduces speculative writes on an isolated former leader. Only a successful Raft client-write result can produce HTTP 201 with `durability: "quorum"`. Followers return 503. Clients discover the replacement leader through `GET /cluster/status`. A timeout or disconnect can leave the outcome unknown. Resubmission may duplicate an already committed batch.

## Persistence and reads

1. The [log store](../../src/cluster/store.rs) serializes writes and uses immediate-durability transactions for votes, log entries and the commit position. An append completes its flush callback after commit. A hole, stale vote or truncation of a committed entry is a storage error.
2. OpenRaft requires a majority to commit a new client entry. The [state machine](../../src/cluster/machine.rs) applies only committed entries, using the existing stable partition router and indexed WAL scanner. The leader-assigned timestamps are part of the replicated command. Applying the same ordered prefix assigns the same partition offsets on every voter.
3. Each voter syncs affected local files and publishes all four read views under one lock. The client waits for the leader's local apply result. A successful acknowledgement does not require every follower to have applied the entry.
4. The leader checks quorum and waits for application with `ensure_linearizable` before taking a query snapshot. A node unable to establish that barrier cannot return a successful data read. Status is a local diagnostic and may lag the cluster. It is not a quorum read.

The journal is authoritative. At restart, the process holds the journal lock, removes its marked stale projection and reconstructs the index and partition WALs from the committed prefix. A surviving uncommitted suffix remains private until committed or replaced. The temporary files are disposable. Never copy one into a single-node directory.

## Failure model and boundaries

- Three voters require two for progress. Five require three. A minority can remain alive but cannot commit new entries. Service resumes when a majority elects a leader and can communicate.
- The [process demo](../../scripts/cluster_demo.py) tests leader loss, majority loss, catch-up and restart from intact storage. The [partition test](../../src/cluster/partition_test.rs) keeps all cores running, drops RPCs across a cut, creates a conflicting uncommitted entry and verifies log repair and identical query results after healing.
- Every voter must retain its own journal. This experiment does not cover power loss, disk replacement, malicious peers, correlated host failure or membership changes. The cluster ID and address checks prevent configuration mix-ups. They provide no peer authentication. Use only a trusted loopback machine.
- There is no snapshot transfer or log purging. A recovering voter catches up from retained entries. Journal size, restart time and projection space grow with history. Dynamic membership and compaction need separate durability and recovery work.

## Compatibility and migration

Build with `--features cluster` and use the separate `cluster` command. Each voter requires `--init` on its first run with an empty directory. Omit the flag on restart. The journal pins the voter ID, cluster ID, ordered member addresses and format version. Changing any of them requires a new cluster. Never initialize a blank replacement for a lost voter in a running group.

Existing `serve` directories remain single-node. There is no automatic conversion or reuse of partition offsets. To evaluate a migration, preserve the original directory, pause producers, export records with their original source timestamps using an independent complete export, ingest them into a fresh group, and reconcile record counts and payloads before switching producers. The bounded query endpoint alone cannot guarantee a complete export when many timestamps tie. A general migration tool is outside this experiment.
