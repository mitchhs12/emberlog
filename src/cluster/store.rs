//! A durable checkpoint plus contiguous Raft suffix is the source of truth.
//! Publish a synced, immutable file before committing its pointer in redb.

use std::{
    fmt::Debug,
    fs::{self, File},
    io,
    ops::RangeBounds,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use openraft::{
    BasicNode, ErrorSubject, ErrorVerb, LogState, RaftLogReader, SnapshotMeta, StorageError, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use redb::{
    Database, Durability, ReadableTable, ReadableTableMetadata, TableDefinition, WriteTransaction,
};
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, watch};

use super::{Entry, LogId, TypeConfig};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta_v1");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v1");
const IDENTITY: &str = "identity";
const VOTE: &str = "vote";
const COMMITTED: &str = "committed";
// Older, uncompacted journals have neither optional key.
const PURGED: &str = "purged";
const SNAPSHOT: &str = "snapshot";
pub(super) const SNAPSHOT_DIR: &str = "raft-snapshots";
const STAGING_PREFIX: &str = "emberlog-staging-";
pub(super) type Meta = SnapshotMeta<u64, BasicNode>;

type StorageResult<T> = Result<T, StorageError<u64>>;

#[derive(Clone)]
pub(super) struct Store {
    db: Arc<Database>,
    writes: Arc<Mutex<()>>,
    pub(super) directory: Arc<PathBuf>,
    pub(super) receiving: watch::Sender<bool>,
}

impl Store {
    pub(super) fn open(path: &Path, identity: &[u8]) -> Result<Self> {
        let db = if path.try_exists()? {
            Database::open(path)?
        } else {
            let db = Database::create(path)?;
            let mut transaction = db.begin_write()?;
            transaction.set_durability(Durability::Immediate);
            {
                let mut meta = transaction.open_table(META)?;
                ensure!(
                    meta.is_empty()? && transaction.open_table(LOG)?.is_empty()?,
                    "refusing to replace an existing Raft store"
                );
                meta.insert(IDENTITY, identity)?;
                meta.insert(VOTE, b"null".as_slice())?;
                meta.insert(COMMITTED, b"null".as_slice())?;
            }
            transaction.commit()?;
            db
        };

        // Opening an existing file must never create missing tables or reset a vote.
        let transaction = db.begin_read()?;
        let meta = transaction.open_table(META)?;
        ensure!(
            meta.get(IDENTITY)?
                .context("missing Raft identity")?
                .value()
                == identity,
            "Raft store identity does not match this node and cluster"
        );
        let _: Option<Vote<u64>> = metadata(&meta, VOTE)?;
        let logs = transaction.open_table(LOG)?;
        let purged = optional::<LogId>(&meta, PURGED)?;
        let snapshot = optional::<Meta>(&meta, SNAPSHOT)?;
        let covered = snapshot.as_ref().and_then(|s| s.last_log_id);
        let committed = metadata::<LogId>(&meta, COMMITTED)?;
        ensure!(
            purged <= covered
                && covered <= committed
                && purged.map(|id| id.index) <= covered.map(|id| id.index)
                && covered.map(|id| id.index) <= committed.map(|id| id.index),
            "invalid Raft snapshot boundary"
        );
        if let Some((key, _)) = logs.last()? {
            let first = next_index(purged)?;
            ensure!(
                logs.first()?.context("missing first log")?.0.value() == first
                    && key
                        .value()
                        .checked_sub(first)
                        .and_then(|n| n.checked_add(1))
                        == Some(logs.len()?),
                "non-contiguous Raft log"
            );
        }
        for id in [covered, committed].into_iter().flatten() {
            verify_commit(&logs, purged, id)?;
        }

        let directory = snapshot_directory(path, identity, snapshot.as_ref())?;
        Ok(Self {
            db: Arc::new(db),
            writes: Arc::default(),
            directory: Arc::new(directory),
            receiving: watch::channel(false).0,
        })
    }

    pub(super) fn snapshot(&self) -> Result<Option<(Meta, File)>> {
        let tx = self.db.begin_read()?;
        let Some(meta) = optional::<Meta>(&tx.open_table(META)?, SNAPSHOT)? else {
            return Ok(None);
        };
        let path = snapshot_path(&self.directory, &meta)?;
        ensure!(path.symlink_metadata()?.is_file(), "invalid snapshot file");
        let file = File::open(path)?;
        Ok(Some((meta, file)))
    }

    // The state machine serializes publication and opening a snapshot for transfer.
    // Never unlink a referenced file before the replacement transaction commits.
    pub(super) async fn publish(
        &self,
        file: tempfile::NamedTempFile,
        snapshot: Meta,
        install: bool,
    ) -> StorageResult<()> {
        let dir = self.directory.clone();
        let retired = self
            .write(
                ErrorSubject::Snapshot(Some(snapshot.signature())),
                move |tx| {
                    let mut meta = tx.open_table(META)?;
                    let mut logs = tx.open_table(LOG)?;
                    let committed = metadata::<LogId>(&meta, COMMITTED)?;
                    let id = snapshot.last_log_id.context("empty snapshot")?;
                    let previous = optional::<Meta>(&meta, SNAPSHOT)?;
                    if let Some(ref old) = previous {
                        ensure!(
                            old == &snapshot
                                || old.last_log_id.is_some_and(|prior| prior.index < id.index),
                            "stale or conflicting snapshot"
                        );
                    }
                    if install {
                        ensure!(
                            committed.is_none_or(|prev| id.index > prev.index && id > prev),
                            "snapshot would rewind committed state"
                        );
                        // OpenRaft has already truncated conflicts before dispatching
                        // install. A matching local uncommitted suffix can be retained.
                        if let Some((last, _)) = logs.last()? {
                            if last.value() >= id.index {
                                verify_commit(&logs, optional(&meta, PURGED)?, id)?;
                            }
                        }
                        logs.retain_in(..=id.index, |_, _| false)?;
                        meta.insert(PURGED, serde_json::to_vec(&id)?.as_slice())?;
                        meta.insert(COMMITTED, serde_json::to_vec(&id)?.as_slice())?;
                    } else {
                        ensure!(
                            committed.is_some_and(|c| c.index >= id.index),
                            "cannot snapshot uncommitted logs"
                        );
                        verify_commit(&logs, optional(&meta, PURGED)?, id)?;
                    }
                    let path = snapshot_path(&dir, &snapshot)?;
                    if previous.as_ref() != Some(&snapshot) {
                        file.persist_noclobber(&path)?;
                        File::open(dir.as_path())?.sync_all()?;
                    }
                    meta.insert(SNAPSHOT, serde_json::to_vec(&snapshot)?.as_slice())?;
                    Ok(previous.filter(|old| old != &snapshot))
                },
            )
            .await?;
        if let Some(old) = retired {
            if let Ok(path) = snapshot_path(&self.directory, &old) {
                if let Err(error) = tokio::fs::remove_file(path).await {
                    tracing::warn!(%error, "could not reclaim previous snapshot");
                }
            }
        }
        Ok(())
    }

    async fn read<T: Send + 'static>(
        &self,
        subject: ErrorSubject<u64>,
        operation: impl FnOnce(&redb::ReadTransaction) -> Result<T> + Send + 'static,
    ) -> StorageResult<T> {
        let db = self.db.clone();
        blocking(subject, ErrorVerb::Read, move || {
            operation(&db.begin_read()?)
        })
        .await
    }

    async fn write<T: Send + 'static>(
        &self,
        subject: ErrorSubject<u64>,
        operation: impl FnOnce(&WriteTransaction) -> Result<T> + Send + 'static,
    ) -> StorageResult<T> {
        // Acquire before scheduling work so concurrent votes, appends and
        // truncations cannot be reordered by the blocking pool. The job owns
        // the guard even if its caller drops the future mid-commit.
        let guard = self.writes.clone().lock_owned().await;
        let db = self.db.clone();
        blocking(subject, ErrorVerb::Write, move || {
            let _guard = guard;
            let mut transaction = db.begin_write()?;
            transaction.set_durability(Durability::Immediate);
            let result = operation(&transaction)?;
            transaction.commit()?;
            Ok(result)
        })
        .await
    }
}

async fn blocking<T: Send + 'static>(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> StorageResult<T> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity)
        .map_err(|error| StorageError::from_io_error(subject, verb, io::Error::other(error)))
}

fn metadata<T: DeserializeOwned>(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<T>> {
    let bytes = table
        .get(key)?
        .with_context(|| format!("missing Raft {key}"))?;
    Ok(serde_json::from_slice(bytes.value())?)
}

fn staging_prefix(identity: &[u8]) -> String {
    format!("{STAGING_PREFIX}{:x}-", Sha256::digest(identity))
}

pub(super) fn stage(dir: &Path) -> Result<tempfile::NamedTempFile> {
    let prefix = staging_prefix(&fs::read(dir.join(".owner"))?);
    Ok(tempfile::Builder::new()
        .prefix(&prefix)
        .rand_bytes(16)
        .tempfile_in(dir)?)
}

// The journal lock excludes another publisher. An interruption before the
// pointer commit may leave a staged file or an unreferenced immutable image.
// Reclaim only our reserved names in a marked, journal-specific directory.
fn snapshot_directory(path: &Path, identity: &[u8], current: Option<&Meta>) -> Result<PathBuf> {
    let dir = if path.file_name().is_some_and(|name| name == "raft.redb") {
        path.with_file_name(SNAPSHOT_DIR)
    } else {
        path.with_extension("snapshots")
    };
    fs::create_dir_all(&dir)?;
    ensure!(
        dir.symlink_metadata()?.is_dir(),
        "invalid snapshot directory"
    );
    let active = current.map(|m| snapshot_path(&dir, m)).transpose()?;
    if let Some(selected) = &active {
        ensure!(
            selected.symlink_metadata()?.is_file(),
            "missing published snapshot"
        );
    }
    let marker = dir.join(".owner");
    if fs::read_dir(&dir)?.next().is_none() {
        fs::write(&marker, identity)?;
        File::open(path.parent().context("journal has no parent")?)?.sync_all()?;
    }
    ensure!(
        marker.symlink_metadata()?.is_file() && fs::read(marker)? == identity,
        "unrecognized snapshot directory"
    );
    let prefix = staging_prefix(identity);
    for item in fs::read_dir(&dir)? {
        let item = item?;
        if !item.file_type()?.is_file() || active.as_ref() == Some(&item.path()) {
            continue;
        }
        let name = item.file_name();
        let name = name.to_string_lossy();
        let staging = name.strip_prefix(&prefix).is_some_and(|suffix| {
            suffix.len() == 16 && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
        });
        let retired = match name.strip_suffix(".snap") {
            Some(id) if id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()) => {
                // Never remove a lookalike file merely because its name is hexadecimal.
                super::machine::image::is_image(&item.path(), id)?
            }
            _ => false,
        };
        if staging || retired {
            fs::remove_file(item.path())?;
        }
    }
    Ok(dir)
}

fn snapshot_path(dir: &Path, meta: &Meta) -> Result<PathBuf> {
    let id = &meta.snapshot_id;
    ensure!(
        id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid snapshot digest"
    );
    Ok(dir.join(format!("{id}.snap")))
}

fn optional<T: DeserializeOwned>(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<T>> {
    Ok(table
        .get(key)?
        .map(|v| serde_json::from_slice(v.value()))
        .transpose()?)
}

fn next_index(boundary: Option<LogId>) -> Result<u64> {
    boundary.map_or(Ok(0), |id| {
        id.index.checked_add(1).context("log index overflow")
    })
}

fn decode(index: u64, bytes: &[u8]) -> Result<Entry> {
    let entry: Entry = serde_json::from_slice(bytes)?;
    ensure!(
        entry.log_id.index == index,
        "Raft entry index does not match key {index}"
    );
    Ok(entry)
}

fn verify_commit(
    logs: &impl ReadableTable<u64, &'static [u8]>,
    purged: Option<LogId>,
    id: LogId,
) -> Result<()> {
    if purged == Some(id) {
        return Ok(());
    }
    let stored = logs
        .get(id.index)?
        .context("committed Raft entry missing")?;
    ensure!(
        decode(id.index, stored.value())?.log_id == id,
        "committed Raft entry has conflicting term"
    );
    Ok(())
}

impl RaftLogReader<TypeConfig> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: R,
    ) -> StorageResult<Vec<Entry>> {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        self.read(ErrorSubject::Logs, move |tx| {
            tx.open_table(LOG)?
                .range(bounds)?
                .map(|item| {
                    let (key, value) = item?;
                    decode(key.value(), value.value())
                })
                .collect()
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for Store {
    type LogReader = Self;

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn get_log_state(&mut self) -> StorageResult<LogState<TypeConfig>> {
        self.read(ErrorSubject::Logs, |tx| {
            let logs = tx.open_table(LOG)?;
            let last_purged_log_id = optional(&tx.open_table(META)?, PURGED)?;
            let last_log_id = match logs.last()? {
                Some((key, value)) => Some(decode(key.value(), value.value())?.log_id),
                None => last_purged_log_id,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }

    async fn read_vote(&mut self) -> StorageResult<Option<Vote<u64>>> {
        self.read(ErrorSubject::Vote, |tx| {
            metadata(&tx.open_table(META)?, VOTE)
        })
        .await
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> StorageResult<()> {
        let vote = *vote;
        self.write(ErrorSubject::Vote, move |tx| {
            let mut meta = tx.open_table(META)?;
            let previous: Option<Vote<u64>> = metadata(&meta, VOTE)?;
            ensure!(
                previous.is_none_or(|prev| vote >= prev),
                "refusing stale vote"
            );
            meta.insert(VOTE, serde_json::to_vec(&vote)?.as_slice())?;
            Ok(())
        })
        .await
    }

    async fn read_committed(&mut self) -> StorageResult<Option<LogId>> {
        self.read(ErrorSubject::Logs, |tx| {
            metadata(&tx.open_table(META)?, COMMITTED)
        })
        .await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> StorageResult<()> {
        self.write(ErrorSubject::Logs, move |tx| {
            let mut meta = tx.open_table(META)?;
            let previous: Option<LogId> = metadata(&meta, COMMITTED)?;
            ensure!(
                committed.map(|id| id.index) >= previous.map(|id| id.index),
                "Raft commit index regressed"
            );
            if let Some(id) = committed {
                verify_commit(&tx.open_table(LOG)?, optional(&meta, PURGED)?, id)?;
                meta.insert(COMMITTED, serde_json::to_vec(&id)?.as_slice())?;
            }
            Ok(())
        })
        .await
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> StorageResult<()>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let result = self
            .write(ErrorSubject::Logs, move |tx| {
                let mut logs = tx.open_table(LOG)?;
                let base = next_index(optional(&tx.open_table(META)?, PURGED)?)?;
                // Conflicts must be resolved by a separate, checked truncate.
                for entry in entries {
                    ensure!(
                        entry.log_id.index
                            == base.checked_add(logs.len()?).context("log overflow")?,
                        "non-contiguous Raft append"
                    );
                    logs.insert(entry.log_id.index, serde_json::to_vec(&entry)?.as_slice())?;
                }
                Ok(())
            })
            .await;
        callback.log_io_completed(
            result
                .as_ref()
                .copied()
                .map_err(|e| io::Error::other(e.to_string())),
        );
        result
    }

    async fn truncate(&mut self, since: LogId) -> StorageResult<()> {
        self.write(ErrorSubject::Logs, move |tx| {
            let committed: Option<LogId> = metadata(&tx.open_table(META)?, COMMITTED)?;
            ensure!(
                committed.is_none_or(|id| since.index > id.index),
                "cannot truncate a committed Raft entry"
            );
            tx.open_table(LOG)?.retain_in(since.index.., |_, _| false)?;
            Ok(())
        })
        .await
    }

    async fn purge(&mut self, id: LogId) -> StorageResult<()> {
        // OpenRaft 0.9 dispatches install to the SM worker and sends purge to
        // the log store concurrently. Never hold the writer lock while waiting.
        let mut receiving = self.receiving.subscribe();
        let pending = *receiving.borrow_and_update();
        if pending
            && self
                .read_committed()
                .await?
                .is_none_or(|last| last.index < id.index)
        {
            let _ = tokio::time::timeout(Duration::from_secs(120), receiving.changed()).await;
        }
        let directory = self.directory.clone();
        self.write(ErrorSubject::Logs, move |tx| {
            let mut meta = tx.open_table(META)?;
            let previous = optional::<LogId>(&meta, PURGED)?;
            if previous == Some(id) {
                return Ok(());
            }
            let snapshot =
                optional::<Meta>(&meta, SNAPSHOT)?.context("purge requires a durable snapshot")?;
            ensure!(
                snapshot
                    .last_log_id
                    .is_some_and(|last| last.index >= id.index)
                    && snapshot_path(&directory, &snapshot)?
                        .symlink_metadata()?
                        .is_file(),
                "purge is not covered by a snapshot"
            );
            let mut logs = tx.open_table(LOG)?;
            verify_commit(&logs, previous, id)?;
            logs.retain_in(..=id.index, |_, _| false)?;
            meta.insert(PURGED, serde_json::to_vec(&id)?.as_slice())?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{CommittedLeaderId, storage::RaftLogStorageExt};

    fn blank(term: u64, index: u64) -> Entry {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(term, 1), index),
            ..Entry::default()
        }
    }

    #[tokio::test]
    async fn votes_and_commits_survive_reopen_and_identity_is_pinned() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.redb");
        let mut store = Store::open(&path, b"a").unwrap();
        assert!(store.read_vote().await.unwrap().is_none());
        let vote = Vote::new_committed(2, 1);
        store.save_vote(&vote).await.unwrap();
        let id = blank(2, 1).log_id;
        store
            .blocking_append([Entry::default(), blank(2, 1)])
            .await
            .unwrap();
        store.save_committed(Some(id)).await.unwrap();
        drop(store);

        assert!(Store::open(&path, b"b").is_err());
        let mut store = Store::open(&path, b"a").unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        assert_eq!(store.read_committed().await.unwrap(), Some(id));
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, Some(id));
        assert!(store.save_vote(&Vote::new(1, 1)).await.is_err());
        assert!(store.save_committed(None).await.is_err());
        assert!(store.purge(id).await.is_err());
        assert!(store.truncate(id).await.is_err());
    }

    #[tokio::test]
    async fn holes_roll_back_the_batch_and_only_uncommitted_conflicts_can_change() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("raft.redb"), b"n").unwrap();
        store.blocking_append([Entry::default()]).await.unwrap();
        store.save_committed(Some(LogId::default())).await.unwrap();
        assert!(
            store
                .blocking_append([blank(1, 1), blank(1, 3)])
                .await
                .is_err()
        );
        assert_eq!(store.try_get_log_entries(..).await.unwrap().len(), 1);
        store
            .blocking_append([blank(1, 1), blank(1, 2)])
            .await
            .unwrap();
        assert!(
            store
                .save_committed(Some(blank(2, 1).log_id))
                .await
                .is_err()
        );
        store.truncate(blank(1, 1).log_id).await.unwrap();
        store.blocking_append([blank(2, 1)]).await.unwrap();
        let entries = store.try_get_log_entries(1..=2).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].log_id, blank(2, 1).log_id);
    }
}
