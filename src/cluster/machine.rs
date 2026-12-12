//! The Raft log is authoritative. The local indexed WAL is a disposable
//! projection, rebuilt by replaying only committed entries on every restart.

use std::{
    fs,
    io::{self, Cursor},
    path::Path,
    sync::{Arc, Mutex, RwLock},
};

use anyhow::{Result, ensure};
use openraft::{
    BasicNode, EntryPayload, ErrorSubject, ErrorVerb, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StoredMembership, storage::RaftStateMachine,
};

use super::{Entry, LogId, PARTITIONS, TypeConfig};
use crate::{
    broker::stable_partition,
    model::RecordPosition,
    wal::{PublishedWal, WalWriter},
};

type Membership = StoredMembership<u64, BasicNode>;
type SmResult<T> = Result<T, StorageError<u64>>;
type Data = Cursor<Vec<u8>>;

#[derive(Clone)]
pub(super) struct View {
    pub partitions: Vec<PublishedWal>,
    pub applied: Option<LogId>,
    // A query may still be scanning after a node begins shutting down.
    _directory: Arc<tempfile::TempDir>,
}

impl View {
    pub fn query(
        &self,
        spec: &crate::query::QuerySpec,
    ) -> Result<(Vec<crate::model::StoredRecord>, crate::wal::ScanStats), crate::wal::WalError>
    {
        crate::broker::scan_views(&self.partitions, spec)
    }
}

pub(super) const VIEW_PREFIX: &str = "emberlog-view-";
pub(super) type SharedView = Arc<RwLock<View>>;

struct Projection {
    writers: Vec<WalWriter>,
    last: Option<LogId>,
    membership: Membership,
    view: SharedView,
}

impl Projection {
    fn apply(&mut self, entries: Vec<Entry>) -> Result<Vec<Vec<RecordPosition>>> {
        let mut result = Vec::with_capacity(entries.len());
        let mut dirty = [false; PARTITIONS];
        for entry in entries {
            let expected = self.last.map_or(0, |id| id.index + 1);
            ensure!(
                entry.log_id.index == expected,
                "non-contiguous application at {expected}"
            );
            let mut positions = Vec::new();
            match entry.payload {
                EntryPayload::Blank => {}
                EntryPayload::Membership(m) => {
                    self.membership = Membership::new(Some(entry.log_id), m);
                }
                EntryPayload::Normal(batch) => {
                    for row in batch.records {
                        let p = stable_partition(&row.labels, PARTITIONS);
                        let (stored, _) = self.writers[p].append_at(row, batch.ingested_at_ns)?;
                        dirty[p] = true;
                        positions.push(RecordPosition {
                            partition: stored.partition,
                            offset: stored.offset,
                        });
                    }
                }
            }
            result.push(positions);
            self.last = Some(entry.log_id);
        }
        for (writer, changed) in self.writers.iter().zip(dirty) {
            if changed {
                writer.sync()?;
            }
        }
        // The whole projection becomes visible in one operation, after all
        // local writes succeed. An I/O failure stops the Raft core.
        let partitions = self
            .writers
            .iter()
            .map(WalWriter::published_snapshot)
            .collect();
        let mut view = self
            .view
            .write()
            .map_err(|_| anyhow::anyhow!("view lock poisoned"))?;
        view.partitions = partitions;
        view.applied = self.last;
        Ok(result)
    }
}

pub(super) struct Machine(Arc<Mutex<Projection>>);

impl Machine {
    #[cfg(test)]
    pub fn create() -> Result<(Self, SharedView)> {
        Self::with_directory(tempfile::tempdir()?)
    }

    pub fn in_voter_dir(root: &Path, identity: &str) -> Result<(Self, SharedView)> {
        // The exclusive redb lock is already held. Only reclaim our marked
        // crash remnants. Never follow a symlink or remove the journal.
        for item in fs::read_dir(root)? {
            let item = item?;
            if item.file_type()?.is_dir()
                && item.file_name().to_string_lossy().starts_with(VIEW_PREFIX)
            {
                let owner = item.path().join(".owner");
                ensure!(
                    owner.symlink_metadata()?.is_file() && fs::read_to_string(owner)? == identity,
                    "unrecognized projection directory"
                );
                fs::remove_dir_all(item.path())?;
            }
        }
        let directory = tempfile::Builder::new()
            .prefix(VIEW_PREFIX)
            .tempdir_in(root)?;
        fs::write(directory.path().join(".owner"), identity)?;
        Self::with_directory(directory)
    }

    fn with_directory(directory: tempfile::TempDir) -> Result<(Self, SharedView)> {
        let directory = Arc::new(directory);
        let mut writers = Vec::new();
        for id in 0..PARTITIONS {
            writers.push(WalWriter::open(directory.path(), u16::try_from(id)?, 16 << 20)?.0);
        }
        let view = Arc::new(RwLock::new(View {
            partitions: writers.iter().map(WalWriter::published_snapshot).collect(),
            applied: None,
            _directory: directory,
        }));
        let state = Projection {
            writers,
            last: None,
            membership: Membership::default(),
            view: view.clone(),
        };
        Ok((Self(Arc::new(Mutex::new(state))), view))
    }
}

fn failure(error: impl std::fmt::Display) -> StorageError<u64> {
    StorageError::from_io_error(
        ErrorSubject::StateMachine,
        ErrorVerb::Write,
        io::Error::other(error.to_string()),
    )
}

pub(super) struct NoSnapshots;

impl RaftSnapshotBuilder<TypeConfig> for NoSnapshots {
    async fn build_snapshot(&mut self) -> SmResult<Snapshot<TypeConfig>> {
        Err(failure("compaction is disabled"))
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = NoSnapshots;

    async fn applied_state(&mut self) -> SmResult<(Option<LogId>, Membership)> {
        let state = self.0.lock().map_err(failure)?;
        Ok((state.last, state.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> SmResult<Vec<Vec<RecordPosition>>>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries = entries.into_iter().collect();
        let state = self.0.clone();
        tokio::task::spawn_blocking(move || {
            state
                .lock()
                .map_err(failure)?
                .apply(entries)
                .map_err(failure)
        })
        .await
        .map_err(failure)?
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        NoSnapshots
    }

    async fn begin_receiving_snapshot(&mut self) -> SmResult<Box<Data>> {
        Err(failure("snapshot transfer is disabled"))
    }

    async fn install_snapshot(
        &mut self,
        _: &SnapshotMeta<u64, BasicNode>,
        _: Box<Data>,
    ) -> SmResult<()> {
        Err(failure("snapshot transfer is disabled"))
    }

    async fn get_current_snapshot(&mut self) -> SmResult<Option<Snapshot<TypeConfig>>> {
        Ok(None)
    }
}
