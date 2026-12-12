//! The Raft journal is the durable source of truth. With snapshots disabled,
//! replay always starts at index zero. A missing prefix is a storage error.

use std::{fmt::Debug, io, ops::RangeBounds, path::Path, sync::Arc};

use anyhow::{Context, Result, ensure};
use openraft::{
    ErrorSubject, ErrorVerb, LogState, RaftLogReader, StorageError, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use redb::{
    Database, Durability, ReadableTable, ReadableTableMetadata, TableDefinition, WriteTransaction,
};
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;

use super::{Entry, LogId, TypeConfig};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta_v1");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v1");
const IDENTITY: &str = "identity";
const VOTE: &str = "vote";
const COMMITTED: &str = "committed";

type StorageResult<T> = Result<T, StorageError<u64>>;

#[derive(Clone)]
pub(super) struct Store {
    db: Arc<Database>,
    writes: Arc<Mutex<()>>,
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
        if let Some((key, _)) = logs.last()? {
            ensure!(
                key.value().checked_add(1) == Some(logs.len()?),
                "non-contiguous Raft log"
            );
        }
        if let Some(id) = metadata(&meta, COMMITTED)? {
            verify_commit(&logs, id)?;
        }
        Ok(Self {
            db: Arc::new(db),
            writes: Arc::default(),
        })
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

    async fn write(
        &self,
        subject: ErrorSubject<u64>,
        operation: impl FnOnce(&WriteTransaction) -> Result<()> + Send + 'static,
    ) -> StorageResult<()> {
        // Acquire before scheduling work so concurrent votes, appends and
        // truncations cannot be reordered by the blocking pool. The job owns
        // the guard even if its caller drops the future mid-commit.
        let guard = self.writes.clone().lock_owned().await;
        let db = self.db.clone();
        blocking(subject, ErrorVerb::Write, move || {
            let _guard = guard;
            let mut transaction = db.begin_write()?;
            transaction.set_durability(Durability::Immediate);
            operation(&transaction)?;
            transaction.commit()?;
            Ok(())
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

fn decode(index: u64, bytes: &[u8]) -> Result<Entry> {
    let entry: Entry = serde_json::from_slice(bytes)?;
    ensure!(
        entry.log_id.index == index,
        "Raft entry index does not match key {index}"
    );
    Ok(entry)
}

fn verify_commit(logs: &impl ReadableTable<u64, &'static [u8]>, id: LogId) -> Result<()> {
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
            let last_log_id = match logs.last()? {
                Some((key, value)) => Some(decode(key.value(), value.value())?.log_id),
                None => None,
            };
            Ok(LogState {
                last_purged_log_id: None,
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
                verify_commit(&tx.open_table(LOG)?, id)?;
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
                // Conflicts must be resolved by a separate, checked truncate.
                for entry in entries {
                    ensure!(
                        entry.log_id.index == logs.len()?,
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

    async fn purge(&mut self, _: LogId) -> StorageResult<()> {
        Err(StorageError::from_io_error(
            ErrorSubject::Logs,
            ErrorVerb::Delete,
            io::Error::other("Raft log purge requires durable snapshots"),
        ))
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
