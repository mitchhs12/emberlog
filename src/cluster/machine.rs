//! Rebuild the disposable indexed WAL from the latest durable snapshot and
//! the remaining committed suffix. Readers pin the generation they observed.

pub(super) mod image;

use std::{
    fs,
    io::{self, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};

use anyhow::{Result, ensure};
use openraft::{
    BasicNode, EntryPayload, ErrorSubject, ErrorVerb, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StoredMembership, storage::RaftStateMachine,
};

use super::{
    Entry, LogId, PARTITIONS, TypeConfig,
    store::{Meta, Store, stage},
};
use crate::{
    broker::stable_partition,
    model::RecordPosition,
    wal::{PublishedWal, WalWriter},
};

type Membership = StoredMembership<u64, BasicNode>;
type SmResult<T> = Result<T, StorageError<u64>>;
type Data = tokio::fs::File;

#[derive(Clone)]
pub(super) struct View {
    pub partitions: Vec<PublishedWal>,
    pub applied: Option<LogId>,
    pub tail: tokio::sync::broadcast::Sender<crate::model::StoredRecord>,
    // A query may still be scanning after a node begins shutting down.
    _directory: Arc<tempfile::TempDir>,
}

#[cfg(test)]
impl View {
    pub fn query(
        &self,
        spec: &crate::query::QuerySpec,
    ) -> Result<(Vec<crate::model::StoredRecord>, crate::wal::ScanStats), crate::wal::WalError>
    {
        crate::broker::scan_views(&self.partitions, spec, None, None)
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
        let mut events = Vec::new();
        let tail = self
            .view
            .read()
            .map_err(|_| anyhow::anyhow!("view lock poisoned"))?
            .tail
            .clone();
        let observing = tail.receiver_count() > 0;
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
                        if observing {
                            events.push(stored);
                        }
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
        drop(view);
        for event in events {
            let _ = tail.send(event);
        }
        Ok(result)
    }
}

#[derive(Clone)]
struct Location {
    root: PathBuf,
    identity: String,
}

pub(super) struct Machine {
    state: Arc<Mutex<Projection>>,
    store: Store,
    location: Option<Location>,
    // Building in the background can overlap appends, but never a second
    // build or installation. Readers see a complete old or new generation.
    snapshots: Arc<tokio::sync::Mutex<()>>,
}

impl Machine {
    #[cfg(test)]
    pub fn create(store: Store) -> Result<(Self, SharedView)> {
        Self::new(None, store)
    }

    pub fn in_voter_dir(root: &Path, identity: &str, store: Store) -> Result<(Self, SharedView)> {
        // Reclaim only marked generations with the journal locked. A crash
        // during creation or cleanup can leave an unmarked directory. Preserve it.
        for item in fs::read_dir(root)? {
            let item = item?;
            if item.file_type()?.is_dir()
                && item.file_name().to_string_lossy().starts_with(VIEW_PREFIX)
            {
                let owner = item.path().join(".owner");
                if owner
                    .symlink_metadata()
                    .is_ok_and(|m| m.is_file() && m.len() == identity.len() as u64)
                    && fs::read_to_string(owner).is_ok_and(|s| s == identity)
                {
                    fs::remove_dir_all(item.path())?;
                }
            }
        }
        Self::new(
            Some(Location {
                root: root.to_owned(),
                identity: identity.to_owned(),
            }),
            store,
        )
    }

    fn new(location: Option<Location>, store: Store) -> Result<(Self, SharedView)> {
        let mut snapshot = store.snapshot()?;
        let projection =
            Projection::rebuild(location.as_ref(), snapshot.as_mut().map(|(m, f)| (&*m, f)))?;
        let view = projection.view.clone();
        Ok((
            Self {
                state: Arc::new(Mutex::new(projection)),
                store,
                location,
                snapshots: Arc::default(),
            },
            view,
        ))
    }

    async fn install(&self, meta: Meta, incoming: Data) -> SmResult<()> {
        let _guard = self.snapshots.lock().await;
        let previous = self.state.lock().map_err(failure)?.last;
        if meta.last_log_id.map(|id| id.index) <= previous.map(|id| id.index) {
            return Err(failure("snapshot would rewind applied state"));
        }
        let directory = self.store.directory.clone();
        let location = self.location.clone();
        let expected = meta.clone();
        let mut input = incoming.into_std().await;
        let (file, mut replacement) = tokio::task::spawn_blocking(move || -> Result<_> {
            // Stage the file and all four partitions before touching any durable
            // pointer or any previously published read view.
            let mut file = stage(&directory)?;
            input.rewind()?;
            io::copy(&mut input, file.as_file_mut())?;
            file.as_file().sync_all()?;
            let projection =
                Projection::rebuild(location.as_ref(), Some((&expected, file.as_file_mut())))?;
            Ok((file, projection))
        })
        .await
        .map_err(failure)?
        .map_err(failure)?;

        self.store.publish(file, meta, true).await?;
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let mut current = state.lock().map_err(failure)?;
            let next_view = replacement.view.read().map_err(failure)?.clone();
            replacement.view = current.view.clone();
            let retired =
                std::mem::replace(&mut *current.view.write().map_err(failure)?, next_view);
            *current = replacement;
            // Dropping a generation may remove files. Do so off the async
            // executor and outside the lock used by incoming readers.
            drop(retired);
            Ok(())
        })
        .await
        .map_err(failure)?
    }
}

impl Projection {
    fn rebuild(
        location: Option<&Location>,
        snapshot: Option<(&Meta, &mut fs::File)>,
    ) -> Result<Self> {
        let directory = if let Some(location) = location {
            let temp = tempfile::Builder::new()
                .prefix(VIEW_PREFIX)
                .tempdir_in(&location.root)?;
            fs::write(temp.path().join(".owner"), &location.identity)?;
            temp
        } else {
            tempfile::tempdir()?
        };
        let mut writers = Vec::new();
        for id in 0..PARTITIONS {
            writers.push(WalWriter::open(directory.path(), u16::try_from(id)?, 16 << 20)?.0);
        }
        let mut last = None;
        let mut membership = Membership::default();
        if let Some((meta, file)) = snapshot {
            image::restore(meta, file, &mut writers)?;
            last = meta.last_log_id;
            membership = meta.last_membership.clone();
        }
        let view = Arc::new(RwLock::new(View {
            partitions: writers.iter().map(WalWriter::published_snapshot).collect(),
            applied: last,
            tail: tokio::sync::broadcast::channel(512).0,
            _directory: Arc::new(directory),
        }));
        Ok(Self {
            writers,
            last,
            membership,
            view,
        })
    }
}

fn failure(error: impl std::fmt::Display) -> StorageError<u64> {
    StorageError::from_io_error(
        ErrorSubject::StateMachine,
        ErrorVerb::Write,
        io::Error::other(error.to_string()),
    )
}

pub(super) struct Builder {
    view: View,
    membership: Membership,
    store: Store,
    snapshots: Arc<tokio::sync::Mutex<()>>,
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    async fn build_snapshot(&mut self) -> SmResult<Snapshot<TypeConfig>> {
        let _guard = self.snapshots.lock().await;
        let view = self.view.clone();
        let membership = self.membership.clone();
        let directory = self.store.directory.clone();
        let (meta, file) =
            tokio::task::spawn_blocking(move || image::build(&view, membership, &directory))
                .await
                .map_err(failure)?
                .map_err(failure)?;
        let reader = file.reopen().map_err(failure)?;
        self.store.publish(file, meta.clone(), false).await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Data::from_std(reader)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = Builder;

    async fn applied_state(&mut self) -> SmResult<(Option<LogId>, Membership)> {
        let state = self.state.lock().map_err(failure)?;
        Ok((state.last, state.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> SmResult<Vec<Vec<RecordPosition>>>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries = entries.into_iter().collect();
        let state = self.state.clone();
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
        let state = self.state.lock().expect("state machine lock poisoned");
        let view = state.view.read().expect("view lock poisoned").clone();
        Builder {
            view,
            membership: state.membership.clone(),
            snapshots: self.snapshots.clone(),
            store: self.store.clone(),
        }
    }

    async fn begin_receiving_snapshot(&mut self) -> SmResult<Box<Data>> {
        let file = tempfile::tempfile_in(self.store.directory.as_path()).map_err(failure)?;
        self.store.receiving.send_replace(true);
        Ok(Box::new(Data::from_std(file)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Data>,
    ) -> SmResult<()> {
        let result = self.install(meta.clone(), *snapshot).await;
        self.store.receiving.send_replace(false);
        result
    }

    async fn get_current_snapshot(&mut self) -> SmResult<Option<Snapshot<TypeConfig>>> {
        let _guard = self.snapshots.lock().await;
        let store = self.store.clone();
        let current = tokio::task::spawn_blocking(move || store.snapshot())
            .await
            .map_err(failure)?
            .map_err(failure)?;
        Ok(current.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(Data::from_std(file)),
        }))
    }
}

#[cfg(test)]
mod tests;
