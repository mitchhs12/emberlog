use std::collections::{BTreeMap, BTreeSet};

use openraft::{
    CommittedLeaderId, RaftLogReader, StorageHelper,
    storage::{RaftLogStorage, RaftLogStorageExt},
};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use super::*;
use crate::{
    cluster::Batch,
    model::{PendingRecord, StoredRecord},
    query::{Direction, QuerySpec},
};

fn entry(index: u64) -> Entry {
    if index == 0 {
        return Entry {
            log_id: LogId::default(),
            payload: EntryPayload::Membership(openraft::Membership::new(
                vec![BTreeSet::from([1, 2, 3])],
                BTreeMap::from([
                    (1, BasicNode::new("one")),
                    (2, BasicNode::new("two")),
                    (3, BasicNode::new("three")),
                ]),
            )),
        };
    }
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(Batch {
            ingested_at_ns: i64::try_from(index).unwrap() + 500,
            records: (0..8)
                .map(|n| PendingRecord {
                    timestamp_ns: n % 2,
                    labels: BTreeMap::from([("stream".into(), n.to_string())]),
                    line: format!("row {index} {n}"),
                })
                .collect(),
        }),
    }
}

async fn commit(store: &mut Store, machine: &mut Machine, index: u64) -> Result<()> {
    let item = entry(index);
    store.blocking_append([item.clone()]).await?;
    store.save_committed(Some(item.log_id)).await?;
    machine.apply([item]).await?;
    Ok(())
}

fn rows(view: &View) -> Result<Vec<StoredRecord>> {
    let spec = QuerySpec::new(BTreeMap::new(), None, Direction::Forward, 500);
    Ok(view.query(&spec)?.0)
}

#[tokio::test]
async fn checkpoint_preserves_membership_and_replays_only_committed_suffix() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("raft.redb");
    let mut store = Store::open(&path, b"node")?;
    let (mut machine, view) = Machine::create(store.clone())?;
    commit(&mut store, &mut machine, 0).await?;
    commit(&mut store, &mut machine, 1).await?;
    let membership = machine.applied_state().await?.1;
    let mut frozen = machine.get_snapshot_builder().await;
    commit(&mut store, &mut machine, 2).await?;
    let expected = rows(&view.read().unwrap())?;
    let snapshot = frozen.build_snapshot().await?;
    assert_eq!(snapshot.meta.last_log_id, Some(entry(1).log_id));
    drop(frozen);
    assert!(store.purge(entry(2).log_id).await.is_err());
    assert_eq!(store.try_get_log_entries(..).await?.len(), 3);

    // Restart once with a durable image and the original log intact, and
    // again once the covered prefix has been physically removed.
    for purge in [false, true] {
        if purge {
            store.purge(entry(1).log_id).await?;
            assert_eq!(store.try_get_log_entries(..).await?.len(), 1);
            store.blocking_append([entry(3)]).await?;
        }
        drop(machine);
        drop(store);
        store = Store::open(&path, b"node")?;
        let (mut restored, active) = Machine::create(store.clone())?;
        assert_eq!(
            restored.applied_state().await?,
            (Some(entry(1).log_id), membership.clone())
        );
        assert_eq!(rows(&active.read().unwrap())?.len(), 8);
        StorageHelper::new(&mut store, &mut restored)
            .get_initial_state()
            .await?;
        assert_eq!(rows(&active.read().unwrap())?, expected);
        machine = restored;
    }
    Ok(())
}

#[tokio::test]
async fn install_is_atomic_pins_old_readers_and_survives_empty_log_restart() -> Result<()> {
    let source_dir = tempfile::tempdir()?;
    let mut source = Store::open(&source_dir.path().join("raft.redb"), b"s")?;
    let (mut leader, latest) = Machine::create(source.clone())?;
    for index in 0..=2 {
        commit(&mut source, &mut leader, index).await?;
    }
    let mut full = leader.get_snapshot_builder().await.build_snapshot().await?;
    let dest = tempfile::tempdir()?;
    let path = dest.path().join("raft.redb");
    let mut store = Store::open(&path, b"dest")?;
    let (mut follower, active) = Machine::create(store.clone())?;
    commit(&mut store, &mut follower, 0).await?;
    commit(&mut store, &mut follower, 1).await?;
    let pinned = active.read().unwrap().clone();
    let before = rows(&pinned)?;

    let mut bad = follower.begin_receiving_snapshot().await?;
    bad.write_all(b"interrupted transfer").await?;
    assert!(follower.install_snapshot(&full.meta, bad).await.is_err());
    assert_eq!(rows(&active.read().unwrap())?, before);
    assert!(store.get_log_state().await?.last_purged_log_id.is_none());

    let mut received = follower.begin_receiving_snapshot().await?;
    tokio::io::copy(&mut full.snapshot, &mut received).await?;
    received.shutdown().await?;
    let id = full.meta.last_log_id.unwrap();
    // Match OpenRaft's concurrent purge and state-machine install commands.
    let (purge, install) = tokio::join!(
        store.purge(id),
        follower.install_snapshot(&full.meta, received)
    );
    install?;
    purge?;
    assert_eq!(rows(&pinned)?, before);
    let expected = rows(&latest.read().unwrap())?;
    assert_eq!(rows(&active.read().unwrap())?, expected);
    assert!(store.try_get_log_entries(..).await?.is_empty());
    drop(follower);
    drop(store);

    let mut store = Store::open(&path, b"dest")?;
    let state = store.get_log_state().await?;
    assert_eq!(state.last_purged_log_id, Some(id));
    assert_eq!(state.last_log_id, Some(id));
    let (mut follower, active) = Machine::create(store.clone())?;
    assert_eq!(rows(&active.read().unwrap())?, expected);
    commit(&mut store, &mut follower, 3).await?;
    full.snapshot.rewind().await?;
    assert!(
        follower
            .install_snapshot(&full.meta, full.snapshot)
            .await
            .is_err()
    );
    assert_eq!(rows(&active.read().unwrap())?.len(), 24);
    Ok(())
}

#[tokio::test]
async fn corrupt_durable_image_stops_recovery_after_compaction() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("raft.redb");
    let mut store = Store::open(&path, b"node")?;
    let (mut machine, _) = Machine::create(store.clone())?;
    commit(&mut store, &mut machine, 0).await?;
    commit(&mut store, &mut machine, 1).await?;
    let snap = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await?;
    store.purge(entry(1).log_id).await?;
    let image = store
        .directory
        .join(format!("{}.snap", snap.meta.snapshot_id));
    drop(snap);
    drop(machine);
    drop(store);
    fs::write(&image, b"truncated")?;
    let store = Store::open(&path, b"node")?;
    assert!(Machine::create(store).is_err());
    assert_eq!(fs::read(image)?, b"truncated");
    Ok(())
}

#[tokio::test]
async fn restart_reclaims_only_owned_orphans_and_keeps_the_selected_image() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("raft.redb");
    let mut store = Store::open(&path, b"node")?;
    let (mut machine, _) = Machine::in_voter_dir(root.path(), "node", store.clone())?;
    commit(&mut store, &mut machine, 0).await?;
    commit(&mut store, &mut machine, 1).await?;
    let built = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await?;
    store.purge(entry(1).log_id).await?;
    let selected = store
        .directory
        .join(format!("{}.snap", built.meta.snapshot_id));
    let foreign_file = store.directory.join(format!("{}.snap", "a".repeat(64)));
    fs::write(&foreign_file, b"unrelated data")?;
    // Simulate a crash between image rename and durable metadata commit.
    commit(&mut store, &mut machine, 2).await?;
    let (meta, tmp) = image::build(
        &machine.state.lock().unwrap().view.read().unwrap(),
        built.meta.last_membership.clone(),
        &store.directory,
    )?;
    let orphan = store.directory.join(format!("{}.snap", meta.snapshot_id));
    tmp.persist(&orphan)?;
    let staged = stage(&store.directory)?.into_temp_path().keep()?;
    let foreign = root.path().join("emberlog-view-unowned");
    fs::create_dir(&foreign)?;
    fs::write(foreign.join(".owner"), "another node")?;
    drop(built);
    drop(machine);
    drop(store);
    let reopened = Store::open(&path, b"node")?;
    let (_, active) = Machine::in_voter_dir(root.path(), "node", reopened)?;
    assert!(!staged.exists() && !orphan.exists());
    assert!(selected.is_file() && foreign.is_dir() && foreign_file.is_file());
    assert_eq!(rows(&active.read().unwrap())?.len(), 8);
    Ok(())
}
