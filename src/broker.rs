use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot};
use tracing::{error, info, warn};

use crate::{
    config::ServerConfig,
    metrics::Metrics,
    model::{IndexedPosition, PartitionStatus, PendingRecord, RecordPosition, StoredRecord},
    query::QuerySpec,
    wal::{PublishedWal, ScanStats, WalError, WalWriter},
};

const MANIFEST_VERSION: u16 = 1;
const QUERY_CONCURRENCY: usize = 4;

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("one or more partition queues are full")]
    Overloaded,
    #[error("broker storage is unavailable: {0}")]
    Unavailable(String),
    #[error("query task failed: {0}")]
    Query(String),
    #[error(transparent)]
    Storage(#[from] WalError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Manifest(#[from] serde_json::Error),
}

#[derive(Debug)]
struct IndexedPendingRecord {
    request_index: usize,
    record: PendingRecord,
}

enum WriterCommand {
    Append {
        enqueued: Instant,
        records: Vec<IndexedPendingRecord>,
        ack: oneshot::Sender<Result<Vec<IndexedPosition>, String>>,
    },
    Shutdown {
        ack: oneshot::Sender<Result<(), String>>,
    },
}

type AppendAck = oneshot::Sender<Result<Vec<IndexedPosition>, String>>;
type PendingAcknowledgement = (AppendAck, Vec<IndexedPosition>);

struct WriterBatch {
    first_enqueued: Instant,
    collection_started: Instant,
    commands: Vec<(Vec<IndexedPendingRecord>, AppendAck)>,
}

#[derive(Debug, Clone)]
struct PartitionRuntimeState {
    wal: PublishedWal,
    error: Option<String>,
    stopped: bool,
}

struct PartitionHandle {
    partition: u16,
    sender: mpsc::Sender<WriterCommand>,
    state: Arc<RwLock<PartitionRuntimeState>>,
    queue_capacity: usize,
}

struct BrokerInner {
    partitions: Vec<PartitionHandle>,
    metrics: Metrics,
    tail: broadcast::Sender<StoredRecord>,
    joins: Mutex<Vec<JoinHandle<()>>>,
    query_slots: Arc<Semaphore>,
    shutting_down: AtomicBool,
}

#[derive(Clone)]
pub struct Broker {
    inner: Arc<BrokerInner>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    format_version: u16,
    partitions: usize,
}

#[derive(Debug, Clone, Copy)]
struct WriterOptions {
    batch_max_records: usize,
    batch_delay: Duration,
}

/// Queue residence spends the first command's collection budget. Once it
/// expires, only poll for commands already waiting when the group started.
/// A zero delay explicitly disables grouping, even with a backlog.
fn collection_wait(
    delay: Duration,
    first_command_age: Duration,
    initial_backlog: usize,
    drained: usize,
) -> Option<Duration> {
    if delay.is_zero() {
        return None;
    }
    let remaining = delay.saturating_sub(first_command_age);
    (drained < initial_backlog || !remaining.is_zero()).then_some(remaining)
}

impl Broker {
    /// Opens every configured partition and starts its dedicated writer thread.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is invalid, the data manifest is
    /// incompatible, WAL recovery detects corruption, or a writer thread cannot start.
    pub fn open(config: &ServerConfig) -> Result<Self, BrokerError> {
        config
            .validate()
            .map_err(|error| BrokerError::Unavailable(error.to_string()))?;
        ensure_manifest(&config.data_dir, config.partitions)?;

        let metrics = Metrics::new(config.partitions)
            .map_err(|error| BrokerError::Unavailable(error.to_string()))?;
        let (tail, _) = broadcast::channel(config.tail_capacity);

        let mut recovered = Vec::with_capacity(config.partitions);
        for partition in 0..config.partitions {
            let partition = u16::try_from(partition)
                .map_err(|_| BrokerError::Unavailable("partition id exceeds u16".to_owned()))?;
            let (writer, report) =
                WalWriter::open(&config.data_dir, partition, config.segment_max_bytes)?;
            recovered.push((writer, report));
        }

        let mut partitions = Vec::with_capacity(config.partitions);
        let mut joins = Vec::with_capacity(config.partitions);
        let options = WriterOptions {
            batch_max_records: config.batch_max_records,
            batch_delay: config.batch_delay(),
        };

        for (writer, report) in recovered {
            let snapshot = writer.published_snapshot();
            let partition = snapshot.partition;
            metrics.add_recovery_truncated(report.truncated_bytes);
            metrics.add_recovered_records(report.recovered_records);
            metrics.set_next_offset(partition, snapshot.next_offset);

            let state = Arc::new(RwLock::new(PartitionRuntimeState {
                wal: snapshot,
                error: None,
                stopped: false,
            }));
            let (sender, receiver) = mpsc::channel(config.queue_capacity);
            let thread_state = Arc::clone(&state);
            let thread_tail = tail.clone();
            let thread_metrics = metrics.clone();
            let join = std::thread::Builder::new()
                .name(format!("emberlog-writer-{partition}"))
                .spawn(move || {
                    writer_loop(
                        writer,
                        receiver,
                        &thread_state,
                        &thread_tail,
                        &thread_metrics,
                        options,
                    );
                })?;

            partitions.push(PartitionHandle {
                partition,
                sender,
                state,
                queue_capacity: config.queue_capacity,
            });
            joins.push(join);
        }

        info!(
            partitions = config.partitions,
            data_dir = %config.data_dir.display(),
            "recovered EmberLog storage"
        );

        Ok(Self {
            inner: Arc::new(BrokerInner {
                partitions,
                metrics,
                tail,
                joins: Mutex::new(joins),
                query_slots: Arc::new(Semaphore::new(QUERY_CONCURRENCY)),
                shutting_down: AtomicBool::new(false),
            }),
        })
    }

    /// Routes records to partitions and waits for every durable acknowledgement.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError::Overloaded`] if any required queue is full, or an
    /// unavailable/storage error if a partition writer cannot commit the records.
    pub async fn append(
        &self,
        records: Vec<PendingRecord>,
    ) -> Result<Vec<RecordPosition>, BrokerError> {
        if self.inner.shutting_down.load(Ordering::Acquire) {
            return Err(BrokerError::Unavailable(
                "broker is shutting down".to_owned(),
            ));
        }

        let mut grouped: BTreeMap<usize, Vec<IndexedPendingRecord>> = BTreeMap::new();
        for (request_index, record) in records.into_iter().enumerate() {
            let partition = stable_partition(&record.labels, self.inner.partitions.len());
            grouped
                .entry(partition)
                .or_default()
                .push(IndexedPendingRecord {
                    request_index,
                    record,
                });
        }

        let mut reserved = Vec::with_capacity(grouped.len());
        for (partition, records) in grouped {
            let handle = &self.inner.partitions[partition];
            match handle.sender.clone().try_reserve_owned() {
                Ok(permit) => reserved.push((partition, records, permit)),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.inner.metrics.inc_backpressure();
                    return Err(BrokerError::Overloaded);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(BrokerError::Unavailable(format!(
                        "partition {partition} writer is closed"
                    )));
                }
            }
        }

        let mut acknowledgements = Vec::with_capacity(reserved.len());
        for (partition, records, permit) in reserved {
            let (ack, receiver) = oneshot::channel();
            permit.send(WriterCommand::Append {
                enqueued: Instant::now(),
                records,
                ack,
            });
            let handle = &self.inner.partitions[partition];
            self.inner.metrics.set_queue_depth(
                handle.partition,
                handle
                    .queue_capacity
                    .saturating_sub(handle.sender.capacity()),
            );
            acknowledgements.push(receiver);
        }

        let mut positions = Vec::new();
        for receiver in acknowledgements {
            let result = receiver.await.map_err(|_| {
                BrokerError::Unavailable(
                    "partition writer stopped before acknowledgement".to_owned(),
                )
            })?;
            positions.extend(result.map_err(BrokerError::Unavailable)?);
        }
        positions.sort_by_key(|position| position.request_index);
        Ok(positions
            .into_iter()
            .map(|position| position.position)
            .collect())
    }

    /// Scans committed WAL snapshots and merges a bounded result set.
    ///
    /// # Errors
    ///
    /// Returns an error when the query executor stops or a committed WAL frame
    /// cannot be read and validated.
    pub async fn query(&self, spec: QuerySpec) -> Result<Vec<StoredRecord>, BrokerError> {
        let permit = Arc::clone(&self.inner.query_slots)
            .acquire_owned()
            .await
            .map_err(|_| BrokerError::Unavailable("query executor is shutting down".to_owned()))?;
        let snapshots = self
            .inner
            .partitions
            .iter()
            .map(|partition| read_lock(&partition.state).wal.clone())
            .collect::<Vec<_>>();
        let direction = spec.direction;
        let limit = spec.limit;
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut records = Vec::with_capacity(limit.saturating_mul(2));
            let mut stats = ScanStats::default();
            for snapshot in &snapshots {
                records.extend(snapshot.scan(&spec, &mut stats)?);
                records
                    .sort_by_key(|record| (record.timestamp_ns, record.partition, record.offset));
                if !direction.is_forward() {
                    records.reverse();
                }
                records.truncate(limit);
            }
            Ok::<_, WalError>((records, stats))
        })
        .await
        .map_err(|error| BrokerError::Query(error.to_string()))?;

        match result {
            Ok((records, stats)) => {
                self.inner.metrics.add_query_scan(
                    stats.frames,
                    stats.segments_scanned,
                    stats.segments_skipped,
                );
                self.inner.metrics.observe_query("ok");
                Ok(records)
            }
            Err(error) => {
                self.inner.metrics.observe_query("error");
                Err(BrokerError::Storage(error))
            }
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StoredRecord> {
        self.inner.tail.subscribe()
    }

    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    pub fn partition_statuses(&self) -> Vec<PartitionStatus> {
        self.inner
            .partitions
            .iter()
            .map(|handle| {
                let state = read_lock(&handle.state);
                PartitionStatus {
                    partition: handle.partition,
                    next_offset: state.wal.next_offset,
                    segments: state.wal.segment_count(),
                    queue_depth: handle
                        .queue_capacity
                        .saturating_sub(handle.sender.capacity()),
                    healthy: state.error.is_none() && !state.stopped,
                    error: state.error.clone(),
                }
            })
            .collect()
    }

    pub fn is_ready(&self) -> bool {
        !self.inner.shutting_down.load(Ordering::Acquire)
            && self.inner.partitions.iter().all(|partition| {
                let state = read_lock(&partition.state);
                state.error.is_none() && !state.stopped
            })
    }

    /// Drains, synchronizes, and joins every partition writer.
    ///
    /// # Errors
    ///
    /// Returns an error when a writer is already unavailable or cannot synchronize
    /// its active segment.
    pub async fn shutdown(&self) -> Result<(), BrokerError> {
        if self.inner.shutting_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        let mut acknowledgements = Vec::with_capacity(self.inner.partitions.len());
        let mut shutdown_error = None;
        for partition in &self.inner.partitions {
            let (ack, receiver) = oneshot::channel();
            if partition
                .sender
                .send(WriterCommand::Shutdown { ack })
                .await
                .is_err()
            {
                shutdown_error.get_or_insert_with(|| {
                    format!("partition {} writer is already closed", partition.partition)
                });
            } else {
                acknowledgements.push(receiver);
            }
        }

        for acknowledgement in acknowledgements {
            match acknowledgement.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    shutdown_error.get_or_insert(error);
                }
                Err(_) => {
                    shutdown_error
                        .get_or_insert_with(|| "writer stopped during shutdown".to_owned());
                }
            }
        }

        let joins = {
            let mut guard = mutex_lock(&self.inner.joins);
            std::mem::take(&mut *guard)
        };
        tokio::task::spawn_blocking(move || {
            for join in joins {
                let _ = join.join();
            }
        })
        .await
        .map_err(|error| BrokerError::Unavailable(error.to_string()))?;
        if let Some(error) = shutdown_error {
            Err(BrokerError::Unavailable(error))
        } else {
            Ok(())
        }
    }
}

// One dedicated thread owns each receiver. poll_recv registers this waker
// before returning Pending, so an enqueue racing park_timeout leaves a token.
struct WriterWake(thread::Thread);

impl Wake for WriterWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn writer_loop(
    mut wal: WalWriter,
    mut receiver: mpsc::Receiver<WriterCommand>,
    state: &Arc<RwLock<PartitionRuntimeState>>,
    tail: &broadcast::Sender<StoredRecord>,
    metrics: &Metrics,
    options: WriterOptions,
) {
    let partition = read_lock(state).wal.partition;
    let waker = Waker::from(Arc::new(WriterWake(thread::current())));
    let mut context = Context::from_waker(&waker);

    while let Some(first) = receiver.blocking_recv() {
        let collection_started = Instant::now();
        let initial_backlog = receiver.len();
        metrics.set_queue_depth(partition, initial_backlog);
        if let WriterCommand::Shutdown { ack } = first {
            let result = wal.sync().map_err(|error| error.to_string());
            if let Err(error) = &result {
                mark_failed(state, error.clone());
            } else {
                write_lock(state).stopped = true;
            }
            let _ = ack.send(result);
            return;
        }

        let WriterCommand::Append {
            enqueued,
            records,
            ack,
        } = first
        else {
            unreachable!("shutdown is handled above")
        };
        let mut batch_records = records.len();
        let mut batch = WriterBatch {
            first_enqueued: enqueued,
            collection_started,
            commands: vec![(records, ack)],
        };
        let mut shutdown_ack = None;

        while batch_records < options.batch_max_records {
            let Some(wait) = collection_wait(
                options.batch_delay,
                enqueued.elapsed(),
                initial_backlog,
                batch.commands.len() - 1,
            ) else {
                break;
            };
            match receiver.poll_recv(&mut context) {
                Poll::Ready(Some(WriterCommand::Append { records, ack, .. })) => {
                    batch_records += records.len();
                    batch.commands.push((records, ack));
                }
                Poll::Ready(Some(WriterCommand::Shutdown { ack })) => {
                    shutdown_ack = Some(ack);
                    break;
                }
                Poll::Pending if wait.is_zero() => break,
                Poll::Pending => thread::park_timeout(wait),
                Poll::Ready(None) => break,
            }
        }
        metrics.set_queue_depth(partition, receiver.len());

        if let Err(error) = commit_batch(&mut wal, batch, state, tail, metrics) {
            error!(partition, error = %error, "partition writer failed and was poisoned");
            mark_failed(state, error);
            if let Some(ack) = shutdown_ack {
                let _ = ack.send(Err("writer failed before shutdown".to_owned()));
            }
            return;
        }

        if let Some(ack) = shutdown_ack {
            write_lock(state).stopped = true;
            let _ = ack.send(Ok(()));
            return;
        }
    }

    if let Err(error) = wal.sync() {
        warn!(partition, error = %error, "failed to sync after all writer handles closed");
        mark_failed(state, error.to_string());
    } else {
        write_lock(state).stopped = true;
    }
}

fn commit_batch(
    wal: &mut WalWriter,
    batch: WriterBatch,
    state: &RwLock<PartitionRuntimeState>,
    tail: &broadcast::Sender<StoredRecord>,
    metrics: &Metrics,
) -> Result<(), String> {
    let append_started = Instant::now();
    let mut acknowledgements: Vec<PendingAcknowledgement> =
        Vec::with_capacity(batch.commands.len());
    let mut committed = Vec::new();
    let mut written_bytes = 0_u64;

    for (records, ack) in batch.commands {
        let mut positions = Vec::with_capacity(records.len());
        for indexed in records {
            let (record, frame_bytes) = match wal.append(indexed.record) {
                Ok(value) => value,
                Err(error) => {
                    let message = error.to_string();
                    let _ = ack.send(Err(message.clone()));
                    for (pending_ack, _) in acknowledgements {
                        let _ = pending_ack.send(Err(message.clone()));
                    }
                    return Err(message);
                }
            };
            written_bytes =
                written_bytes.saturating_add(u64::try_from(frame_bytes).unwrap_or(u64::MAX));
            positions.push(IndexedPosition {
                request_index: indexed.request_index,
                position: RecordPosition {
                    partition: record.partition,
                    offset: record.offset,
                },
            });
            committed.push(record);
        }
        acknowledgements.push((ack, positions));
    }

    let sync_started = Instant::now();
    if let Err(error) = wal.sync() {
        let message = error.to_string();
        for (ack, _) in acknowledgements {
            let _ = ack.send(Err(message.clone()));
        }
        return Err(message);
    }
    let publish_started = Instant::now();
    metrics.add_wal_bytes(written_bytes);
    metrics.add_ingested_records(u64::try_from(committed.len()).unwrap_or(u64::MAX));
    let snapshot = wal.published_snapshot();
    metrics.set_next_offset(snapshot.partition, snapshot.next_offset);
    write_lock(state).wal = snapshot;

    for record in committed {
        let _ = tail.send(record);
    }
    // Observe one sample per successful partition group, independent of its
    // record count. The queue sample belongs to the first dequeued command.
    let publish_elapsed = publish_started.elapsed();
    metrics.observe_fsync(publish_started - sync_started);
    metrics
        .writer
        .queue_wait
        .observe((batch.collection_started - batch.first_enqueued).as_secs_f64());
    metrics
        .writer
        .collection
        .observe((append_started - batch.collection_started).as_secs_f64());
    metrics
        .writer
        .wal_append
        .observe((sync_started - append_started).as_secs_f64());
    metrics
        .writer
        .publish
        .observe(publish_elapsed.as_secs_f64());
    for (ack, positions) in acknowledgements {
        let _ = ack.send(Ok(positions));
    }
    Ok(())
}

pub fn stable_partition(labels: &BTreeMap<String, String>, partitions: usize) -> usize {
    debug_assert!(partitions > 0);
    let mut hasher = Hasher::new();
    for (key, value) in labels {
        let key_len = u32::try_from(key.len()).unwrap_or(u32::MAX);
        let value_len = u32::try_from(value.len()).unwrap_or(u32::MAX);
        hasher.update(&key_len.to_le_bytes());
        hasher.update(key.as_bytes());
        hasher.update(&value_len.to_le_bytes());
        hasher.update(value.as_bytes());
    }
    usize::try_from(hasher.finalize()).unwrap_or(0) % partitions
}

fn ensure_manifest(data_dir: &Path, partitions: usize) -> Result<(), BrokerError> {
    fs::create_dir_all(data_dir)?;
    let path = data_dir.join("manifest.json");
    if path.exists() {
        let bytes = fs::read(&path)?;
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        if manifest.format_version != MANIFEST_VERSION {
            return Err(BrokerError::Unavailable(format!(
                "data format version {} is unsupported",
                manifest.format_version
            )));
        }
        if manifest.partitions != partitions {
            return Err(BrokerError::Unavailable(format!(
                "data directory was created with {} partitions; configured {partitions}",
                manifest.partitions
            )));
        }
        return Ok(());
    }

    let temporary = data_dir.join("manifest.json.tmp");
    if temporary.exists() {
        let bytes = fs::read(&temporary)?;
        let manifest: Manifest = serde_json::from_slice(&bytes).map_err(|error| {
            BrokerError::Unavailable(format!(
                "incomplete temporary manifest requires manual inspection: {error}"
            ))
        })?;
        if manifest.format_version != MANIFEST_VERSION || manifest.partitions != partitions {
            return Err(BrokerError::Unavailable(
                "temporary manifest does not match the configured storage layout".to_owned(),
            ));
        }
        fs::rename(&temporary, &path)?;
        File::open(data_dir)?.sync_all()?;
        return Ok(());
    }

    let contains_partition_data = fs::read_dir(data_dir)?.filter_map(Result::ok).any(|entry| {
        entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("partition-"))
    });
    if contains_partition_data {
        return Err(BrokerError::Unavailable(
            "partition data exists without a manifest; refusing to guess its layout".to_owned(),
        ));
    }

    let manifest = Manifest {
        format_version: MANIFEST_VERSION,
        partitions,
    };
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(&serde_json::to_vec_pretty(&manifest)?)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(&temporary, &path)?;
    File::open(data_dir)?.sync_all()?;
    Ok(())
}

fn mark_failed(state: &RwLock<PartitionRuntimeState>, error: String) {
    let mut state = write_lock(state);
    state.error = Some(error);
    state.stopped = true;
}

fn read_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn mutex_lock<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    lock.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;

    #[test]
    fn collection_budget_counts_time_already_spent_queued() {
        let delay = Duration::from_millis(2);
        assert_eq!(collection_wait(delay, Duration::ZERO, 0, 0), Some(delay));
        assert_eq!(
            collection_wait(delay, Duration::from_micros(1_800), 0, 0),
            Some(Duration::from_micros(200))
        );
        assert_eq!(collection_wait(delay, delay, 0, 0), None);
        assert_eq!(collection_wait(Duration::ZERO, Duration::ZERO, 8, 0), None);
    }

    #[test]
    fn expired_groups_only_drain_the_original_backlog_without_parking() {
        let delay = Duration::from_millis(2);
        let age = Duration::from_millis(7);
        assert_eq!(collection_wait(delay, age, 2, 0), Some(Duration::ZERO));
        assert_eq!(collection_wait(delay, age, 2, 1), Some(Duration::ZERO));
        assert_eq!(collection_wait(delay, age, 2, 2), None);
        assert_eq!(collection_wait(delay, age, 2, 3), None);
    }

    #[test]
    fn stable_partition_is_independent_of_insertion_order() {
        let first = BTreeMap::from([
            ("service".to_owned(), "api".to_owned()),
            ("region".to_owned(), "us-east".to_owned()),
        ]);
        let mut second = BTreeMap::new();
        second.insert("region".to_owned(), "us-east".to_owned());
        second.insert("service".to_owned(), "api".to_owned());
        assert_eq!(stable_partition(&first, 16), stable_partition(&second, 16));
    }

    #[test]
    fn manifest_prevents_partition_count_changes() {
        let directory = tempfile::tempdir().unwrap();
        ensure_manifest(directory.path(), 4).unwrap();
        let error = ensure_manifest(directory.path(), 8).unwrap_err();
        assert!(error.to_string().contains("created with 4 partitions"));
    }

    fn small_queues(directory: &tempfile::TempDir, partitions: usize) -> ServerConfig {
        ServerConfig {
            bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            data_dir: directory.path().to_path_buf(),
            partitions,
            segment_max_bytes: 64 * 1024,
            queue_capacity: 1,
            batch_max_records: 32,
            batch_delay_ms: 0,
            max_body_bytes: 1024 * 1024,
            tail_capacity: 32,
        }
    }

    #[tokio::test]
    async fn records_one_sample_per_stage_for_a_multi_record_partition_commit() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = small_queues(&directory, 1);
        config.batch_delay_ms = 2;
        let broker = Broker::open(&config).unwrap();
        let row = PendingRecord {
            timestamp_ns: 1,
            labels: BTreeMap::from([("service".to_owned(), "test".to_owned())]),
            line: "batch".to_owned(),
        };
        broker.append(vec![row; 3]).await.unwrap();
        let encoded = broker.metrics().encode().unwrap();
        for stage in [
            "writer_queue_wait_seconds",
            "writer_collection_seconds",
            "writer_wal_append_seconds",
            "wal_fsync_duration_seconds",
            "writer_publish_seconds",
        ] {
            let count = format!("emberlog_{stage}_count 1");
            assert!(encoded.lines().any(|line| line == count), "{count}");
        }
        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_full_partition_queue_returns_backpressure_without_enqueuing() {
        let directory = tempfile::tempdir().unwrap();
        let broker = Broker::open(&small_queues(&directory, 1)).unwrap();
        let held_capacity = broker.inner.partitions[0]
            .sender
            .clone()
            .try_reserve_owned()
            .unwrap();

        let error = broker
            .append(vec![PendingRecord {
                timestamp_ns: 1,
                labels: BTreeMap::from([("service".to_owned(), "test".to_owned())]),
                line: "must not be queued".to_owned(),
            }])
            .await
            .unwrap_err();
        assert!(matches!(error, BrokerError::Overloaded));
        assert_eq!(broker.partition_statuses()[0].next_offset, 0);

        drop(held_capacity);
        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn overload_on_the_second_partition_releases_the_first_reservation() {
        let directory = tempfile::tempdir().unwrap();
        let broker = Broker::open(&small_queues(&directory, 2)).unwrap();
        let records: Vec<_> = [1, 0]
            .into_iter()
            .map(|partition| {
                let labels = (0..64)
                    .map(|n| BTreeMap::from([("stream".to_owned(), n.to_string())]))
                    .find(|labels| stable_partition(labels, 2) == partition)
                    .unwrap();
                PendingRecord {
                    timestamp_ns: 1,
                    labels,
                    line: "batch".to_owned(),
                }
            })
            .collect();
        // The broker reserves queues in partition order, regardless of request order.
        let held = broker.inner.partitions[1].sender.try_reserve().unwrap();
        assert!(matches!(
            broker.append(records.clone()).await,
            Err(BrokerError::Overloaded)
        ));
        assert_eq!(broker.inner.partitions[0].sender.capacity(), 1);
        drop(held);
        let positions = broker.append(records).await.unwrap();
        // A retry starts at zero in *both* partitions and returns positions in input order.
        assert_eq!((positions[0].partition, positions[0].offset), (1, 0));
        assert_eq!((positions[1].partition, positions[1].offset), (0, 0));
        broker.shutdown().await.unwrap();
    }
}
