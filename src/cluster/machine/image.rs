//! Stream a pinned projection in partition/offset order. The format has no
//! filesystem paths and no memory allocation proportional to retained rows.

use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Seek, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::{LogId, Membership, Meta, PARTITIONS, View, stage};
use crate::{
    model::{PendingRecord, RECORD_VERSION},
    wal::{WalWriter, encode_frame, read_frame},
};

const MAGIC: &[u8; 8] = b"EMBRSNP1";
const MAX_HEADER: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Header {
    last: LogId,
    membership: Membership,
    offsets: [u64; PARTITIONS],
}

// The digest travels in OpenRaft's SnapshotMeta and is also the on-disk key.
// Hash the exact bytes on disk, including the format and membership.
fn digest(file: &mut File) -> Result<String> {
    file.rewind()?;
    let mut hash = Sha256::new();
    io::copy(file, &mut hash)?;
    file.rewind()?;
    Ok(format!("{:x}", hash.finalize()))
}

pub(in crate::cluster) fn is_image(path: &Path, id: &str) -> Result<bool> {
    let mut file = File::open(path)?;
    let mut magic = [0; 8];
    Ok(file.read_exact(&mut magic).is_ok() && &magic == MAGIC && digest(&mut file)? == id)
}

pub(super) fn build(
    view: &View,
    membership: Membership,
    directory: &Path,
) -> Result<(Meta, NamedTempFile)> {
    let last = view.applied.context("no applied log to snapshot")?;
    let header = serde_json::to_vec(&Header {
        last,
        membership: membership.clone(),
        offsets: std::array::from_fn(|p| view.partitions[p].next_offset),
    })?;
    ensure!(header.len() <= MAX_HEADER, "oversized snapshot header");
    let mut file = stage(directory)?;
    let mut out = BufWriter::new(file.as_file_mut());
    out.write_all(MAGIC)?;
    out.write_all(&u32::try_from(header.len())?.to_le_bytes())?;
    out.write_all(&header)?;
    for wal in &view.partitions {
        let mut expected = 0;
        for segment in wal.segments() {
            // Read only through the captured byte boundary even if the active
            // file has grown since acquisition. Never archive a bad WAL frame.
            let mut input = BufReader::new(File::open(&segment.path)?.take(segment.committed_len));
            let mut position = 0;
            while position < segment.committed_len {
                let (row, size) = read_frame(
                    &mut input,
                    segment.committed_len - position,
                    &segment.path,
                    position,
                )?
                .context("premature end of WAL")?;
                ensure!(
                    row.version == RECORD_VERSION
                        && row.partition == wal.partition
                        && row.offset == expected,
                    "invalid WAL sequence during snapshot"
                );
                out.write_all(&encode_frame(&row)?)?;
                position += size;
                expected += 1;
            }
        }
        ensure!(expected == wal.next_offset, "incomplete snapshot partition");
    }
    out.flush()?;
    drop(out);
    file.as_file().sync_all()?;
    let meta = Meta {
        last_log_id: Some(last),
        last_membership: membership,
        snapshot_id: digest(file.as_file_mut())?,
    };
    Ok((meta, file))
}

pub(super) fn restore(meta: &Meta, input: &mut File, writers: &mut [WalWriter]) -> Result<()> {
    ensure!(
        digest(input)? == meta.snapshot_id,
        "snapshot SHA-256 mismatch"
    );
    let size = input.metadata()?.len();
    let mut input = BufReader::new(input);
    let mut magic = [0; 8];
    input.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC, "unsupported snapshot version");
    let mut len = [0; 4];
    input.read_exact(&mut len)?;
    let len = usize::try_from(u32::from_le_bytes(len))?;
    ensure!(len <= MAX_HEADER, "oversized snapshot header");
    let mut header = vec![0; len];
    input.read_exact(&mut header)?;
    let header: Header = serde_json::from_slice(&header)?;
    ensure!(
        Some(header.last) == meta.last_log_id
            && header.membership == meta.last_membership
            && header
                .membership
                .log_id()
                .is_none_or(|id| id.index <= header.last.index),
        "snapshot metadata mismatch"
    );
    let mut position = 12 + u64::try_from(len)?;
    for (p, writer) in writers.iter_mut().enumerate() {
        for expected in 0..header.offsets[p] {
            let (row, bytes) =
                read_frame(&mut input, size - position, Path::new("snapshot"), position)?
                    .context("premature end of snapshot")?;
            ensure!(
                row.version == RECORD_VERSION
                    && usize::from(row.partition) == p
                    && crate::broker::stable_partition(&row.labels, PARTITIONS) == p
                    && row.offset == expected,
                "invalid snapshot record sequence"
            );
            writer.append_at(
                PendingRecord {
                    timestamp_ns: row.timestamp_ns,
                    labels: row.labels,
                    line: row.line,
                },
                row.ingested_at_ns,
            )?;
            position += bytes;
        }
        writer.sync()?;
    }
    ensure!(position == size, "trailing snapshot bytes");
    Ok(())
}
