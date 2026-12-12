//! Reopen real WALs at each fault point. All damaged files live in a temporary directory.

use std::{collections::BTreeMap, fs, path::Path};

use emberlog::{
    model::PendingRecord,
    query::{Direction, QuerySpec},
    wal::{WalError, WalWriter, scan_partition},
};
use tempfile::tempdir;

fn record(sequence: i64) -> PendingRecord {
    PendingRecord {
        timestamp_ns: sequence,
        labels: BTreeMap::from([("service".to_owned(), "storage".to_owned())]),
        line: format!("record {sequence}"),
    }
}

#[test]
fn every_tail_cut_preserves_the_synced_prefix_and_reuses_only_missing_offsets() {
    const SEGMENT_BYTES: u64 = 64 * 1024;
    let directory = tempdir().unwrap();
    let open = || WalWriter::open(directory.path(), 0, SEGMENT_BYTES).unwrap();
    let (mut writer, _) = open();
    // The unacknowledged frame would start the next 128-record index block.
    let mut expected: Vec<_> = (0..128)
        .map(|i| writer.append(record(i)).unwrap().0)
        .collect();
    writer.sync().unwrap();
    let path = writer.snapshot().segments[0].path.clone();
    let (last, frame_len) = writer.append(record(128)).unwrap();
    expected.push(last);
    drop(writer);

    let intact = fs::read(&path).unwrap();
    let prefix_len = intact.len() - frame_len;
    let all = QuerySpec::new(
        BTreeMap::new(),
        None,
        Direction::Forward,
        expected.len() + 1,
    );
    for retained in 0..=frame_len {
        fs::write(&path, &intact[..prefix_len + retained]).unwrap();
        let (mut recovered, report) = open();
        // Even without an acknowledgement, a fully written frame must survive.
        let complete = retained == frame_len;
        let count = expected.len() - usize::from(!complete);
        let end = if complete { intact.len() } else { prefix_len };
        let removed = if complete { 0 } else { retained };
        assert_eq!(report.truncated_bytes, removed as u64, "cut {retained}");
        assert_eq!(report.recovered_records, count as u64, "cut {retained}");
        assert_eq!(fs::read(&path).unwrap(), &intact[..end], "cut {retained}");
        let snapshot = recovered.snapshot();
        assert_eq!(snapshot.next_offset, count as u64, "cut {retained}");
        assert_eq!(
            scan_partition(&snapshot, &all).unwrap(),
            &expected[..count],
            "cut {retained}"
        );
        let (next, _) = recovered.append(record(999)).unwrap();
        assert_eq!(next.offset, count as u64, "cut {retained}");
    }
    println!("{} tail states, including the intact frame", frame_len + 1);
}

fn expect_corruption(root: &Path, file: &Path, bytes: &[u8], checksum: bool) {
    fs::write(file, bytes).unwrap();
    let Err(WalError::Corruption {
        path,
        position,
        reason,
    }) = WalWriter::open(root, 0, 1)
    else {
        panic!(
            "expected corruption in {} ({} bytes)",
            file.display(),
            bytes.len()
        );
    };
    assert_eq!(path, file);
    assert_eq!(position, 0);
    if checksum {
        assert!(reason.contains("checksum mismatch"), "{reason}");
    }
    assert_eq!(fs::read(file).unwrap(), bytes, "recovery altered evidence");
}

#[test]
fn torn_closed_frames_and_every_payload_bit_flip_fail_without_repair() {
    let directory = tempdir().unwrap();
    let root = directory.path();
    // Force one frame per segment so the same faults hit both closed and active files.
    let (mut writer, _) = WalWriter::open(root, 0, 1).unwrap();
    let first = writer.append(record(0)).unwrap().0;
    let second = writer.append(record(1)).unwrap().0;
    writer.sync().unwrap();
    let snapshot = writer.snapshot();
    drop(writer);

    let mut faults = 0;
    for (i, stored) in [first, second].iter().enumerate() {
        let file = &snapshot.segments[i].path;
        let mut frame = fs::read(file).unwrap();
        if i == 0 {
            for retained in 0..frame.len() {
                expect_corruption(root, file, &frame[..retained], false);
                faults += 1;
            }
        }
        // Locate the actual payload without duplicating the header format.
        let payload = serde_json::to_vec(stored).unwrap();
        assert!(frame.ends_with(&payload));
        for byte in frame.len() - payload.len()..frame.len() {
            for bit in 0..8 {
                frame[byte] ^= 1 << bit;
                expect_corruption(root, file, &frame, true);
                frame[byte] ^= 1 << bit;
                faults += 1;
            }
        }
        fs::write(file, &frame).unwrap();
    }
    let (_, report) = WalWriter::open(root, 0, 1).unwrap();
    assert_eq!(report.recovered_records, 2);
    assert_eq!(report.truncated_bytes, 0);
    println!("{faults} rejected closed-segment cuts and payload bit flips");
}
