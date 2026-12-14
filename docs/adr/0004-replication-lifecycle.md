# ADR 0004. Recover replicas from a checkpoint and a committed log suffix

**Status** Experimental. This decision supersedes the full-log replay, fixed voter set and loopback-only peer transport in [ADR 0003](0003-replicated-mode.md). The default `serve` command keeps its [single-node contract](0002-durable-ack.md).

## Decision

One Raft group orders batches across four partitions. The leader assigns timestamps before replication. Every replica applies batches in commit order, preserving partition offsets despite out-of-order event times. The [state machine](../../src/cluster/machine.rs) syncs affected files and publishes all four read views together. HTTP 201 requires quorum commitment and leader application. An interrupted response can still leave a committed batch, so retries can duplicate records.

## Durable recovery boundary

To limit journal replay, rebuild query WALs and indexes from the snapshot selected by `raft.redb` and the committed entries after its last log ID.

1. **Capture.** Pin the applied log ID, membership and immutable read views. The [image writer](../../src/cluster/machine/image.rs) streams records in partition and offset order up to each captured byte boundary. The versioned image includes next offsets and frame checksums. SHA-256 covers the entire file.
2. **Publish.** Sync the staged file, persist it under its digest in `raft-snapshots/`, then sync the directory. The [log store](../../src/cluster/store.rs) commits the image pointer in an immediate-durability transaction before retiring the old image. A crash before that commit leaves the previous recovery point authoritative.
3. **Compact.** Purge only a prefix covered by a published image. Removing entries and advancing the purge boundary share a transaction. By default the node requests a snapshot after 4,096 new Raft entries and keeps 128 covered entries for incremental catch-up. Compaction preserves every user record. Image size, restore work and temporary disk requirements still grow with history.
4. **Recover.** Check journal continuity and enforce `purged ≤ snapshot ≤ committed` by log index. Validate the selected image, restore membership and offsets, then replay the committed suffix. Missing or corrupt selected images stop recovery. Uncommitted entries stay invisible.

A follower behind the retained prefix receives the image in chunks of up to 128 KiB. It verifies the digest, metadata, frame checksums, routing and offset sequence while building fresh partition files. Installation commits the snapshot pointer, covered-prefix removal and commit boundary together before switching readers. Existing readers keep their old generation. An incomplete transfer cannot replace the published view.

## Membership and trust

The [catalog](../../src/cluster/mod.rs) fixes up to nine ordered peer addresses. Bootstrap selects the first three or five. Stable configurations require three or five distinct catalog IDs. The leader admits a learner before promotion and requires its matched index to cover the leader's applied index. Before starting a change it checks for fresh replies from all promoted learners and a majority of the proposed voters. [OpenRaft joint consensus](https://docs.rs/openraft/0.9.21/openraft/raft/struct.Raft.html#method.change_membership) requires majorities of both old and new voter sets. After interruption, retry the intended final set. Demoted voters remain learners until explicitly retired. Retirement removes replication membership but does not revoke a certificate or free an identity for reuse.

Non-loopback peers require [mutual TLS](../../src/cluster/transport.rs) and a dedicated cluster CA. Each certificate binds the advertised IP and a unique `node-N.emberlog` identity. [RPC checks](../../src/cluster/network.rs) bind the authenticated sender to the claimed node and check the recipient. The client API and dashboard stay on loopback. [Administration](../../src/cluster/admin.rs) requires a configured bearer token. Plaintext mode assumes trusted loopback peers.

## Upgrade boundary

An unchanged plaintext loopback group with every catalog entry in its bootstrap set retains its v1 journal identity. Older journals can open without snapshot metadata. Keep the original catalog, bootstrap count, node ID, cluster ID and TLS mode across restarts. Changing these requires a fresh group and explicit migration. Standalone WALs cannot be imported automatically. Never reinitialize a lost voter journal in place.

**Do not downgrade after purge.** A full-log reader cannot recover a missing prefix. Preserve a consistent pre-upgrade backup and keep each journal with its selected snapshot. The [recovery tests](../../src/cluster/machine/tests.rs) and [lifecycle demo](../../scripts/replication_demo.py) cover crash boundaries and replica catch-up under the intact-storage failure model.
