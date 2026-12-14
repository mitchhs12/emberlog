mod index;

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use crc32fast::Hasher;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::{
    model::{PendingRecord, RECORD_VERSION, StoredRecord, now_ns},
    query::QuerySpec,
};

const FRAME_MAGIC: [u8; 4] = *b"EMBR";
const FRAME_HEADER_LEN: usize = 16;
const FRAME_FLAGS: u16 = 0;
const MAX_FRAME_PAYLOAD: usize = 512 * 1024;
const SEGMENT_PREFIX: &str = "segment-";
const SEGMENT_SUFFIX: &str = ".wal";

#[derive(Debug, Error)]
pub enum WalError {
    #[error("WAL I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("record payload is {actual} bytes; maximum is {maximum} bytes")]
    RecordTooLarge { actual: usize, maximum: usize },
    #[error("WAL corruption in {path} at byte {position}: {reason}")]
    Corruption {
        path: PathBuf,
        position: u64,
        reason: String,
    },
    #[error("partition offset space is exhausted")]
    OffsetOverflow,
    #[error("internal WAL invariant failed: {0}")]
    Invariant(&'static str),
}

#[derive(Debug, Clone)]
pub struct SegmentMeta {
    pub path: PathBuf,
    pub base_offset: u64,
    pub last_offset: Option<u64>,
    pub committed_len: u64,
    pub min_timestamp_ns: Option<i64>,
    pub max_timestamp_ns: Option<i64>,
    index: index::Index,
    origin: Option<[u8; 32]>,
}

impl SegmentMeta {
    fn empty(path: PathBuf, base_offset: u64) -> Self {
        Self {
            path,
            base_offset,
            last_offset: None,
            committed_len: 0,
            min_timestamp_ns: None,
            max_timestamp_ns: None,
            index: index::Index::default(),
            origin: None,
        }
    }

    fn observe(&mut self, record: &StoredRecord, frame_len: usize) {
        if record.offset == 0 {
            // Includes the stored ingest time. Replicas and reopened WALs agree.
            self.origin = Some(
                Sha256::digest(serde_json::to_vec(record).expect("serializable frame")).into(),
            );
        }
        self.last_offset = Some(record.offset);
        let start = self.committed_len;
        self.committed_len += u64::try_from(frame_len).unwrap_or(u64::MAX);
        self.index.observe(record, start, self.committed_len);
        self.min_timestamp_ns = Some(
            self.min_timestamp_ns
                .map_or(record.timestamp_ns, |current| {
                    current.min(record.timestamp_ns)
                }),
        );
        self.max_timestamp_ns = Some(
            self.max_timestamp_ns
                .map_or(record.timestamp_ns, |current| {
                    current.max(record.timestamp_ns)
                }),
        );
    }

    fn overlaps(&self, start_ns: i64, end_ns: i64) -> bool {
        let after_start = self
            .max_timestamp_ns
            .is_none_or(|maximum| maximum >= start_ns);
        let before_end = self
            .min_timestamp_ns
            .is_none_or(|minimum| minimum <= end_ns);
        after_start && before_end
    }
}

#[derive(Debug, Clone)]
pub struct WalSnapshot {
    pub partition: u16,
    pub next_offset: u64,
    pub segments: Vec<SegmentMeta>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct RecoveryReport {
    pub truncated_bytes: u64,
    pub recovered_records: u64,
}

// The broker shares the sealed segment table until rotation. A query pins both
// Arcs under the partition lock and performs all I/O after releasing it.
#[derive(Debug, Clone)]
pub(crate) struct PublishedWal {
    pub partition: u16,
    pub next_offset: u64,
    sealed: Arc<Vec<SegmentMeta>>,
    active: Arc<SegmentMeta>,
}

impl PublishedWal {
    pub fn segment_count(&self) -> usize {
        self.sealed.len() + 1
    }

    pub(crate) fn segments(&self) -> impl DoubleEndedIterator<Item = &SegmentMeta> {
        self.sealed
            .iter()
            .chain(std::iter::once(self.active.as_ref()))
    }

    pub fn origin(&self) -> Option<[u8; 32]> {
        self.sealed.first().unwrap_or(&self.active).origin
    }

    // Seek within the immutable view. Only the first block can contain a
    // prefix to discard, regardless of the number of earlier segments.
    pub fn replay(
        &self,
        offset: u64,
        until: u64,
        stats: &mut ScanStats,
    ) -> Result<Vec<StoredRecord>, WalError> {
        if offset > until || until > self.next_offset {
            return Err(WalError::Invariant("invalid replay bounds"));
        }
        let mut rows = Vec::new();
        let mut next = offset;
        let skip = self
            .sealed
            .partition_point(|s| s.last_offset.is_some_and(|end| end < next));
        stats.segments_skipped += skip as u64;
        for segment in self.sealed[skip..]
            .iter()
            .chain(std::iter::once(self.active.as_ref()))
        {
            if next == until {
                break;
            }
            let relative = next
                .checked_sub(segment.base_offset)
                .ok_or(WalError::Invariant("missing replay segment"))?;
            let (block_offset, mut pos) = segment
                .index
                .seek(relative)
                .ok_or(WalError::Invariant("missing replay block"))?;
            let mut expected = segment.base_offset + block_offset;
            let mut file = File::open(&segment.path)?;
            file.seek(SeekFrom::Start(pos))?;
            let mut reader = BufReader::new(
                file.take(
                    segment
                        .committed_len
                        .checked_sub(pos)
                        .ok_or(WalError::Invariant("index extends beyond committed WAL"))?,
                ),
            );
            stats.segments_scanned += 1;
            while pos < segment.committed_len && next < until {
                let (row, bytes) =
                    read_frame(&mut reader, segment.committed_len - pos, &segment.path, pos)?
                        .ok_or(WalError::Invariant("incomplete replay frame"))?;
                if row.partition != self.partition || row.offset != expected {
                    return Err(corruption(&segment.path, pos, "unexpected replay position"));
                }
                stats.frames += 1;
                if row.offset == next {
                    rows.push(row);
                    next += 1;
                }
                pos += bytes;
                expected += 1;
            }
        }
        if next != until {
            return Err(WalError::Invariant("incomplete replay range"));
        }
        Ok(rows)
    }

    pub fn scan(
        &self,
        spec: &QuerySpec,
        window: Window,
        stats: &mut ScanStats,
    ) -> Result<Vec<StoredRecord>, WalError> {
        scan::<true>(self.segments(), spec, window, stats)
    }
}

pub struct WalWriter {
    partition_dir: PathBuf,
    segment_max_bytes: u64,
    active_file: File,
    view: PublishedWal,
}

impl WalWriter {
    /// Recovers a partition and opens its final segment for appends.
    ///
    /// # Errors
    ///
    /// Returns an error for filesystem failures, incompatible or corrupt frames,
    /// non-contiguous offsets, or an invalid internal segment state.
    pub fn open(
        data_dir: &Path,
        partition: u16,
        segment_max_bytes: u64,
    ) -> Result<(Self, RecoveryReport), WalError> {
        let partition_dir = data_dir.join(format!("partition-{partition:04}"));
        fs::create_dir_all(&partition_dir)?;

        let (mut segments, next_offset, report) = recover_segments(&partition_dir, partition)?;
        if segments.is_empty() {
            let path = create_segment(&partition_dir, next_offset)?;
            segments.push(SegmentMeta::empty(path, next_offset));
        }

        let active = segments
            .pop()
            .ok_or(WalError::Invariant("recovery produced no active segment"))?;
        let active_file = OpenOptions::new()
            .append(true)
            .read(true)
            .open(&active.path)?;

        Ok((
            Self {
                partition_dir,
                segment_max_bytes,
                active_file,
                view: PublishedWal {
                    partition,
                    next_offset,
                    sealed: Arc::new(segments),
                    active: Arc::new(active),
                },
            },
            report,
        ))
    }

    /// Appends one framed record and assigns the next partition offset.
    ///
    /// The caller must invoke [`Self::sync`] before publishing the updated snapshot
    /// or acknowledging the record.
    ///
    /// # Errors
    ///
    /// Returns an error when serialization, rotation, writing, or offset assignment fails.
    pub fn append(&mut self, pending: PendingRecord) -> Result<(StoredRecord, usize), WalError> {
        self.append_at(pending, now_ns())
    }

    pub(crate) fn append_at(
        &mut self,
        pending: PendingRecord,
        ingested_at_ns: i64,
    ) -> Result<(StoredRecord, usize), WalError> {
        let record = StoredRecord {
            version: RECORD_VERSION,
            partition: self.view.partition,
            offset: self.view.next_offset,
            timestamp_ns: pending.timestamp_ns,
            ingested_at_ns,
            labels: pending.labels,
            line: pending.line,
        };
        let frame = encode_frame(&record)?;
        let frame_len = u64::try_from(frame.len()).unwrap_or(u64::MAX);

        let active_len = self.view.active.committed_len;
        if active_len > 0 && active_len.saturating_add(frame_len) > self.segment_max_bytes {
            self.rotate()?;
        }

        self.active_file.write_all(&frame)?;
        Arc::make_mut(&mut self.view.active).observe(&record, frame.len());
        self.view.next_offset = self
            .view
            .next_offset
            .checked_add(1)
            .ok_or(WalError::OffsetOverflow)?;
        Ok((record, frame.len()))
    }

    /// Synchronizes the active segment to the filesystem durability boundary.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the filesystem cannot synchronize the file.
    pub fn sync(&self) -> Result<(), WalError> {
        self.active_file.sync_data()?;
        Ok(())
    }

    pub fn snapshot(&self) -> WalSnapshot {
        WalSnapshot {
            partition: self.view.partition,
            next_offset: self.view.next_offset,
            segments: self.view.segments().cloned().collect(),
        }
    }

    pub(crate) fn published_snapshot(&self) -> PublishedWal {
        self.view.clone()
    }

    fn rotate(&mut self) -> Result<(), WalError> {
        self.active_file.sync_data()?;
        let path = create_segment(&self.partition_dir, self.view.next_offset)?;
        self.active_file = OpenOptions::new().append(true).read(true).open(&path)?;
        let next = Arc::new(SegmentMeta::empty(path, self.view.next_offset));
        let previous = std::mem::replace(&mut self.view.active, next);
        Arc::make_mut(&mut self.view.sealed).push(Arc::unwrap_or_clone(previous));
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(crate) struct ScanStats {
    pub frames: u64,
    pub segments_scanned: u64,
    pub segments_skipped: u64,
}

/// Scans committed segment boundaries while retaining only the requested top-k records.
///
/// # Errors
///
/// Returns an error if a scanned segment cannot be opened or a read frame fails validation.
pub fn scan_partition(
    snapshot: &WalSnapshot,
    spec: &QuerySpec,
) -> Result<Vec<StoredRecord>, WalError> {
    scan_partition_with_stats(snapshot, spec, &mut ScanStats::default())
}

pub(crate) fn scan_partition_with_stats(
    snapshot: &WalSnapshot,
    spec: &QuerySpec,
    stats: &mut ScanStats,
) -> Result<Vec<StoredRecord>, WalError> {
    scan::<true>(snapshot.segments.iter(), spec, Window::default(), stats)
}

fn ordered<T>(
    mut items: impl DoubleEndedIterator<Item = T>,
    reverse: bool,
) -> impl Iterator<Item = T> {
    std::iter::from_fn(move || {
        if reverse {
            items.next_back()
        } else {
            items.next()
        }
    })
}

pub(crate) type OrderKey = (i64, u16, u64);

#[derive(Clone, Copy, Default)]
pub(crate) struct Window {
    pub after: Option<OrderKey>,
    pub until: Option<u64>,
}

impl Window {
    fn includes(self, record: &StoredRecord, forward: bool) -> bool {
        self.until.is_none_or(|end| record.offset < end)
            && self.after.is_none_or(|last| {
                let key = (record.timestamp_ns, record.partition, record.offset);
                if forward { key > last } else { key < last }
            })
    }
}

// Tests also instantiate the original fixed-range, append-order scan.
fn scan<'a, const PRUNE: bool>(
    segments: impl DoubleEndedIterator<Item = &'a SegmentMeta>,
    spec: &QuerySpec,
    window: Window,
    stats: &mut ScanStats,
) -> Result<Vec<StoredRecord>, WalError> {
    let mut best = TopK::new(spec, window);
    let terms = index::terms(&spec.selector);
    let reverse = PRUNE && !spec.direction.is_forward();
    for segment in ordered(segments, reverse) {
        let mut file = None;
        let (start, end) = best.bounds::<PRUNE>();
        if window.until.is_none_or(|end| segment.base_offset < end) && segment.overlaps(start, end)
        {
            // Missing metadata cannot prove that a region is safe to skip.
            if !PRUNE || segment.min_timestamp_ns.is_none() || segment.max_timestamp_ns.is_none() {
                best.read_span(segment, &mut file, 0, segment.committed_len, stats)?;
            } else {
                for block in ordered(segment.index.candidates(&terms), reverse) {
                    let (start, end) = best.bounds::<PRUNE>();
                    if block.min <= end && block.max >= start {
                        best.read_span(segment, &mut file, block.start, block.end, stats)?;
                    }
                }
            }
        }
        if file.is_some() {
            stats.segments_scanned += 1;
        } else {
            stats.segments_skipped += 1;
        }
    }
    Ok(best.finish())
}

struct TopK<'a> {
    window: Window,
    spec: &'a QuerySpec,
    earliest: BinaryHeap<RankedRecord>,
    latest: BinaryHeap<Reverse<RankedRecord>>,
}

impl<'a> TopK<'a> {
    fn new(spec: &'a QuerySpec, window: Window) -> Self {
        Self {
            window,
            spec,
            earliest: BinaryHeap::new(),
            latest: BinaryHeap::new(),
        }
    }

    fn bounds<const PRUNE: bool>(&self) -> (i64, i64) {
        let mut start = self.spec.start_ns;
        let mut end = self.spec.end_ns;
        if let Some((time, _, _)) = self.window.after {
            if self.spec.direction.is_forward() {
                start = start.max(time);
            } else {
                end = end.min(time);
            }
        }
        // Only a full heap of matches establishes a cutoff. Equal timestamps
        // remain eligible because partition and offset break ties.
        if PRUNE && self.spec.limit > 0 {
            if self.earliest.len() == self.spec.limit {
                end = self.earliest.peek().expect("nonempty heap").0.timestamp_ns;
            } else if self.latest.len() == self.spec.limit {
                let Reverse(worst) = self.latest.peek().expect("nonempty heap");
                start = worst.0.timestamp_ns;
            }
        }
        (start, end)
    }

    fn read_span(
        &mut self,
        segment: &SegmentMeta,
        file: &mut Option<File>,
        mut position: u64,
        end: u64,
        stats: &mut ScanStats,
    ) -> Result<(), WalError> {
        if end > segment.committed_len {
            return Err(WalError::Invariant("index extends beyond committed WAL"));
        }
        let file = match file {
            Some(file) => file,
            None => file.insert(File::open(&segment.path)?),
        };
        file.seek(SeekFrom::Start(position))?;
        // Buffer contiguous decodes without prefetching a skipped block.
        let mut span = BufReader::new(file.take(end - position));
        while position < end {
            let (record, frame_len) =
                read_frame(&mut span, end - position, &segment.path, position)?.ok_or_else(
                    || WalError::Corruption {
                        path: segment.path.clone(),
                        position,
                        reason: "unexpected end before the committed boundary".to_owned(),
                    },
                )?;
            position += frame_len;
            stats.frames += 1;
            if self
                .window
                .includes(&record, self.spec.direction.is_forward())
                && self.spec.matches(&record)
            {
                if self.spec.direction.is_forward() {
                    self.earliest.push(RankedRecord(record));
                    if self.earliest.len() > self.spec.limit {
                        self.earliest.pop();
                    }
                } else {
                    self.latest.push(Reverse(RankedRecord(record)));
                    if self.latest.len() > self.spec.limit {
                        self.latest.pop();
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Vec<StoredRecord> {
        let mut records: Vec<_> = if self.spec.direction.is_forward() {
            self.earliest.into_iter().map(|ranked| ranked.0).collect()
        } else {
            self.latest
                .into_iter()
                .map(|Reverse(ranked)| ranked.0)
                .collect()
        };
        records.sort_by_key(|record| (record.timestamp_ns, record.partition, record.offset));
        records
    }
}

#[derive(Debug)]
struct RankedRecord(StoredRecord);

impl RankedRecord {
    fn key(&self) -> (i64, u16, u64) {
        (self.0.timestamp_ns, self.0.partition, self.0.offset)
    }
}

impl PartialEq for RankedRecord {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for RankedRecord {}

impl PartialOrd for RankedRecord {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedRecord {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

fn recover_segments(
    partition_dir: &Path,
    partition: u16,
) -> Result<(Vec<SegmentMeta>, u64, RecoveryReport), WalError> {
    let mut paths = fs::read_dir(partition_dir)?
        .filter_map(Result::ok)
        .filter_map(|entry| parse_segment_base(&entry.path()).map(|base| (base, entry.path())))
        .collect::<Vec<_>>();
    paths.sort_by_key(|(base, _)| *base);

    let mut segments = Vec::with_capacity(paths.len());
    let mut expected_offset = 0_u64;
    let mut report = RecoveryReport::default();

    for (index, (base_offset, path)) in paths.iter().enumerate() {
        let is_final = index + 1 == paths.len();
        if *base_offset != expected_offset {
            return Err(corruption(
                path,
                0,
                format!(
                    "segment base offset {base_offset} does not match expected {expected_offset}"
                ),
            ));
        }

        let mut file = OpenOptions::new().read(true).write(is_final).open(path)?;
        let original_len = file.metadata()?.len();
        let mut meta = SegmentMeta::empty(path.clone(), *base_offset);
        let mut position = 0_u64;

        while position < original_len {
            let remaining = original_len - position;
            match read_frame(&mut file, remaining, path, position) {
                Ok(Some((record, frame_len))) => {
                    if record.version != RECORD_VERSION {
                        return Err(corruption(
                            path,
                            position,
                            format!("record version {} is unsupported", record.version),
                        ));
                    }
                    if record.partition != partition {
                        return Err(corruption(
                            path,
                            position,
                            format!("record belongs to partition {}", record.partition),
                        ));
                    }
                    if record.offset != expected_offset {
                        return Err(corruption(
                            path,
                            position,
                            format!(
                                "record offset {} does not match expected {expected_offset}",
                                record.offset
                            ),
                        ));
                    }
                    meta.observe(&record, usize::try_from(frame_len).unwrap_or(usize::MAX));
                    expected_offset = expected_offset
                        .checked_add(1)
                        .ok_or(WalError::OffsetOverflow)?;
                    report.recovered_records += 1;
                    position += frame_len;
                }
                Ok(None) => break,
                Err(WalError::Corruption { reason, .. })
                    if is_final && reason.starts_with("incomplete frame") =>
                {
                    let truncated = original_len - position;
                    file.set_len(position)?;
                    file.sync_data()?;
                    report.truncated_bytes += truncated;
                    break;
                }
                Err(error) => return Err(error),
            }
        }

        if meta.last_offset.is_none() && !is_final {
            return Err(corruption(path, 0, "only the final segment may be empty"));
        }
        segments.push(meta);
    }

    Ok((segments, expected_offset, report))
}

pub(crate) fn encode_frame(record: &StoredRecord) -> Result<Vec<u8>, WalError> {
    let payload = serde_json::to_vec(record)?;
    if payload.len() > MAX_FRAME_PAYLOAD {
        return Err(WalError::RecordTooLarge {
            actual: payload.len(),
            maximum: MAX_FRAME_PAYLOAD,
        });
    }

    let payload_len = u32::try_from(payload.len()).map_err(|_| WalError::RecordTooLarge {
        actual: payload.len(),
        maximum: MAX_FRAME_PAYLOAD,
    })?;
    let checksum = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&FRAME_MAGIC);
    frame.extend_from_slice(&RECORD_VERSION.to_le_bytes());
    frame.extend_from_slice(&FRAME_FLAGS.to_le_bytes());
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

pub(crate) fn read_frame(
    reader: &mut impl Read,
    remaining: u64,
    path: &Path,
    position: u64,
) -> Result<Option<(StoredRecord, u64)>, WalError> {
    if remaining == 0 {
        return Ok(None);
    }
    if remaining < u64::try_from(FRAME_HEADER_LEN).unwrap_or(u64::MAX) {
        return Err(corruption(
            path,
            position,
            "incomplete frame header at segment tail",
        ));
    }

    let mut header = [0_u8; FRAME_HEADER_LEN];
    reader.read_exact(&mut header)?;
    if header[0..4] != FRAME_MAGIC {
        return Err(corruption(path, position, "invalid frame magic"));
    }

    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != RECORD_VERSION {
        return Err(corruption(
            path,
            position,
            format!("unsupported frame version {version}"),
        ));
    }
    let flags = u16::from_le_bytes([header[6], header[7]]);
    if flags != FRAME_FLAGS {
        return Err(corruption(
            path,
            position,
            format!("unsupported frame flags {flags}"),
        ));
    }

    let payload_len = u32::from_le_bytes(header[8..12].try_into().expect("four-byte slice"));
    let payload_len = usize::try_from(payload_len).unwrap_or(usize::MAX);
    if payload_len > MAX_FRAME_PAYLOAD {
        return Err(corruption(
            path,
            position,
            format!("frame payload {payload_len} exceeds {MAX_FRAME_PAYLOAD} bytes"),
        ));
    }
    let frame_len = FRAME_HEADER_LEN.saturating_add(payload_len);
    if remaining < u64::try_from(frame_len).unwrap_or(u64::MAX) {
        return Err(corruption(
            path,
            position,
            "incomplete frame payload at segment tail",
        ));
    }

    let expected_checksum = u32::from_le_bytes(header[12..16].try_into().expect("four-byte slice"));
    let mut payload = vec![0_u8; payload_len];
    reader.read_exact(&mut payload)?;
    let mut hasher = Hasher::new();
    hasher.update(&payload);
    let actual_checksum = hasher.finalize();
    if actual_checksum != expected_checksum {
        return Err(corruption(
            path,
            position,
            format!(
                "checksum mismatch: expected {expected_checksum:#010x}, got {actual_checksum:#010x}"
            ),
        ));
    }

    let record = serde_json::from_slice(&payload)
        .map_err(|error| corruption(path, position, format!("invalid record payload: {error}")))?;
    Ok(Some((record, u64::try_from(frame_len).unwrap_or(u64::MAX))))
}

fn create_segment(partition_dir: &Path, base_offset: u64) -> Result<PathBuf, WalError> {
    let path = partition_dir.join(segment_filename(base_offset));
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)?;
    file.sync_data()?;
    sync_directory(partition_dir)?;
    Ok(path)
}

fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

fn segment_filename(base_offset: u64) -> String {
    format!("{SEGMENT_PREFIX}{base_offset:020}{SEGMENT_SUFFIX}")
}

fn parse_segment_base(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let digits = name
        .strip_prefix(SEGMENT_PREFIX)?
        .strip_suffix(SEGMENT_SUFFIX)?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn corruption(path: &Path, position: u64, reason: impl Into<String>) -> WalError {
    WalError::Corruption {
        path: path.to_path_buf(),
        position,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        io::{Seek, SeekFrom, Write},
    };

    use tempfile::tempdir;

    use super::*;
    use crate::query::{Direction, QuerySpec};

    fn pending(line: impl Into<String>, timestamp_ns: i64) -> PendingRecord {
        PendingRecord {
            timestamp_ns,
            labels: BTreeMap::from([("service".to_owned(), "api".to_owned())]),
            line: line.into(),
        }
    }

    #[test]
    fn recovery_preserves_offsets_and_records() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        writer.append(pending("first", 10)).unwrap();
        writer.append(pending("second", 20)).unwrap();
        writer.sync().unwrap();
        drop(writer);

        let (writer, report) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        assert_eq!(report.recovered_records, 2);
        assert_eq!(writer.snapshot().next_offset, 2);
        let records = scan_partition(
            &writer.snapshot(),
            &QuerySpec {
                selector: BTreeMap::new(),
                contains: None,
                start_ns: i64::MIN,
                end_ns: i64::MAX,
                limit: 10,
                direction: Direction::Forward,
            },
        )
        .unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.line.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
    }

    #[test]
    fn recovery_truncates_only_an_incomplete_final_frame() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        writer.append(pending("durable", 10)).unwrap();
        writer.sync().unwrap();
        let path = writer.snapshot().segments[0].path.clone();
        let valid_len = writer.snapshot().segments[0].committed_len;
        drop(writer);

        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"EMB").unwrap();
        file.sync_data().unwrap();
        drop(file);

        let (writer, report) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        assert_eq!(report.truncated_bytes, 3);
        assert_eq!(writer.snapshot().segments[0].committed_len, valid_len);
        assert_eq!(fs::metadata(path).unwrap().len(), valid_len);
    }

    #[test]
    fn recovery_reuses_the_offset_of_a_torn_payload() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        writer.append(pending("acknowledged", 1)).unwrap();
        writer.sync().unwrap();
        let segment = writer.snapshot().segments[0].clone();
        writer.append(pending("interrupted", 2)).unwrap();
        drop(writer);

        // A whole header and a partial payload made it to disk.
        let file = OpenOptions::new().write(true).open(&segment.path).unwrap();
        let fragment = FRAME_HEADER_LEN as u64 + 3;
        file.set_len(segment.committed_len + fragment).unwrap();
        drop(file);

        let (mut recovered, report) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        assert_eq!(report.truncated_bytes, fragment);
        assert_eq!(report.recovered_records, 1);
        let (replacement, _) = recovered.append(pending("replacement", 3)).unwrap();
        assert_eq!(replacement.offset, 1);
        recovered.sync().unwrap();
        drop(recovered);
        let (_, second) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        assert_eq!(second.truncated_bytes, 0);
        assert_eq!(second.recovered_records, 2);
    }

    #[test]
    fn recovery_never_repairs_an_incomplete_closed_segment() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 200).unwrap();
        writer.append(pending("x".repeat(100), 1)).unwrap();
        writer.append(pending("y".repeat(100), 2)).unwrap();
        writer.sync().unwrap();
        let segments = writer.snapshot().segments;
        assert_eq!(segments.len(), 2);
        drop(writer);

        let path = &segments[0].path;
        let damaged_len = segments[0].committed_len - 1;
        OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(damaged_len)
            .unwrap();
        assert!(matches!(
            WalWriter::open(directory.path(), 0, 200),
            Err(WalError::Corruption { .. })
        ));
        assert_eq!(fs::metadata(path).unwrap().len(), damaged_len);
    }

    #[test]
    fn recovery_rejects_checksum_corruption() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        writer.append(pending("durable", 10)).unwrap();
        writer.sync().unwrap();
        let path = writer.snapshot().segments[0].path.clone();
        drop(writer);

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(FRAME_HEADER_LEN as u64 + 2))
            .unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_data().unwrap();
        drop(file);

        let error = WalWriter::open(directory.path(), 0, 64 * 1024)
            .err()
            .expect("corruption must fail recovery");
        assert!(error.to_string().contains("checksum mismatch"));
    }

    #[test]
    fn rotation_creates_contiguous_segments() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 3, 200).unwrap();
        for index in 0..3 {
            writer.append(pending("x".repeat(100), index)).unwrap();
        }
        writer.sync().unwrap();
        let snapshot = writer.snapshot();
        assert_eq!(snapshot.next_offset, 3);
        assert!(snapshot.segments.len() >= 2);
        assert_eq!(snapshot.segments.first().unwrap().base_offset, 0);
        for pair in snapshot.segments.windows(2) {
            assert_eq!(pair[1].base_offset, pair[0].last_offset.unwrap() + 1);
        }
    }

    #[test]
    fn pruning_matches_the_original_scan_on_the_same_committed_snapshot() {
        let directory = tempdir().unwrap();
        // Force one record per segment. A winner at each far end rules out
        // stopping on the first segment whose bounds cannot improve the heap.
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 1).unwrap();
        for (i, timestamp) in [100, 20, 20, 70, 50, 80, 20, 20, -10]
            .into_iter()
            .enumerate()
        {
            writer
                .append(pending(format!("row {i}"), timestamp))
                .unwrap();
        }
        writer.sync().unwrap();
        let snapshot = writer.snapshot();
        writer.append(pending("outside snapshot", 500)).unwrap();
        writer.sync().unwrap();

        for direction in [Direction::Forward, Direction::Backward] {
            for (start, end, limit, contains) in [
                (i64::MIN, i64::MAX, 1, None),
                (0, 80, 3, None),
                (20, 20, 2, None),
                (i64::MIN, i64::MAX, 2, Some("row 3")),
                (i64::MIN, i64::MAX, 10, None),
            ] {
                let spec = QuerySpec::new(
                    BTreeMap::new(),
                    contains.map(str::to_owned),
                    direction,
                    limit,
                )
                .with_time_range(start, end);
                let mut stats = ScanStats::default();
                let expected = scan::<false>(
                    snapshot.segments.iter(),
                    &spec,
                    Window::default(),
                    &mut ScanStats::default(),
                )
                .unwrap();
                let actual = scan_partition_with_stats(&snapshot, &spec, &mut stats).unwrap();
                assert_eq!(actual, expected, "{spec:?}");
                assert_eq!(stats.segments_scanned + stats.segments_skipped, 9);
                if start == 20 {
                    assert_eq!(stats.frames, 4, "ties must remain eligible");
                } else if contains.is_some() || limit > 9 {
                    assert_eq!(stats.frames, 9, "not enough matches for a cutoff");
                }
            }
        }
    }

    #[test]
    fn published_views_share_sealed_segments_and_keep_their_own_active_boundary() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        for i in 0..512 {
            writer.append(pending("row", i)).unwrap();
        }
        writer.sync().unwrap();
        let old = writer.published_snapshot();
        assert!(!old.sealed.is_empty());
        writer.append(pending("later", 512)).unwrap();
        writer.sync().unwrap();
        let new = writer.published_snapshot();
        assert!(Arc::ptr_eq(&old.sealed, &new.sealed));
        assert!(!Arc::ptr_eq(&old.active, &new.active));
        let query = QuerySpec::new(
            BTreeMap::new(),
            Some("later".into()),
            Direction::Backward,
            1,
        );
        assert!(
            old.scan(&query, Window::default(), &mut ScanStats::default())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            new.scan(&query, Window::default(), &mut ScanStats::default())
                .unwrap()[0]
                .offset,
            512
        );
    }

    #[test]
    fn ordered_queries_read_only_the_first_competitive_segment() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 1).unwrap();
        for timestamp in 0..20 {
            writer.append(pending("ordered", timestamp)).unwrap();
        }
        writer.sync().unwrap();
        let mut snapshot = writer.snapshot();
        for direction in [Direction::Forward, Direction::Backward] {
            let spec = QuerySpec::new(BTreeMap::new(), None, direction, 1);
            let mut stats = ScanStats::default();
            let expected = scan::<false>(
                snapshot.segments.iter(),
                &spec,
                Window::default(),
                &mut ScanStats::default(),
            )
            .unwrap();
            let actual = scan_partition_with_stats(&snapshot, &spec, &mut stats).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(stats.frames, 1);
            assert_eq!(stats.segments_skipped, 19);
        }

        // Missing bounds are never proof that a segment is safe to skip.
        snapshot.segments[10].min_timestamp_ns = None;
        snapshot.segments[10].max_timestamp_ns = None;
        let spec = QuerySpec::new(BTreeMap::new(), None, Direction::Backward, 1);
        let mut stats = ScanStats::default();
        scan_partition_with_stats(&snapshot, &spec, &mut stats).unwrap();
        assert_eq!(stats.frames, 2);
    }

    #[test]
    fn replay_seeks_into_a_late_page_and_validates_the_frames_it_reads() {
        let dir = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(dir.path(), 0, 16 << 20).unwrap();
        for i in 0..8600 {
            writer.append(pending("tick", -i)).unwrap();
        }
        writer.sync().unwrap();
        let snapshot = writer.published_snapshot();
        let mut stats = ScanStats::default();
        let rows = snapshot.replay(8319, 8322, &mut stats).unwrap();
        assert_eq!(
            rows.iter().map(|r| r.offset).collect::<Vec<_>>(),
            [8319, 8320, 8321]
        );
        assert_eq!(stats.frames, 127 + 3);
        let segment = &snapshot.active;
        let mut file = OpenOptions::new().write(true).open(&segment.path).unwrap();
        let position = segment.index.seek(8320).unwrap().1;
        file.seek(SeekFrom::Start(position + FRAME_HEADER_LEN as u64))
            .unwrap();
        file.write_all(b"!").unwrap();
        assert!(matches!(
            snapshot.replay(8320, 8321, &mut stats),
            Err(WalError::Corruption { .. })
        ));
    }

    #[test]
    fn bounded_scan_selects_by_timestamp_not_append_order() {
        let directory = tempdir().unwrap();
        let (mut writer, _) = WalWriter::open(directory.path(), 0, 64 * 1024).unwrap();
        writer.append(pending("late", 100)).unwrap();
        writer.append(pending("early", 1)).unwrap();
        writer.append(pending("middle", 50)).unwrap();
        writer.sync().unwrap();

        let forward = scan_partition(
            &writer.snapshot(),
            &QuerySpec {
                selector: BTreeMap::new(),
                contains: None,
                start_ns: i64::MIN,
                end_ns: i64::MAX,
                limit: 2,
                direction: Direction::Forward,
            },
        )
        .unwrap();
        assert_eq!(
            forward
                .iter()
                .map(|record| record.line.as_str())
                .collect::<Vec<_>>(),
            ["early", "middle"]
        );

        let backward = scan_partition(
            &writer.snapshot(),
            &QuerySpec {
                selector: BTreeMap::new(),
                contains: None,
                start_ns: i64::MIN,
                end_ns: i64::MAX,
                limit: 2,
                direction: Direction::Backward,
            },
        )
        .unwrap();
        assert_eq!(
            backward
                .iter()
                .map(|record| record.line.as_str())
                .collect::<Vec<_>>(),
            ["middle", "late"]
        );
    }
}
