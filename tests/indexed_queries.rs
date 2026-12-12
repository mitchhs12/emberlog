use emberlog::{
    model::{PendingRecord, StoredRecord},
    query::{Direction, LabelSelector, QuerySpec},
    wal::{WalSnapshot, WalWriter, scan_partition},
};

const SEGMENT_BYTES: u64 = 96 * 1024;

fn records() -> impl Iterator<Item = PendingRecord> {
    let mut seed = 0x51a7_2026_u32;
    (0..1_537).map(move |i| {
        // Reproducible disorder with ties, including across 128-frame boundaries.
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        let timestamp_ns = match i {
            127 | 128 => i64::MAX,
            255 | 256 => i64::MIN,
            _ => i64::from(seed % 41) - 20,
        };
        let labels = LabelSelector::from([
            ("request".into(), i.to_string()),
            ("service".into(), format!("svc-{}", i % 7)),
            ("zone".into(), format!("z-{}", i % 3)),
        ]);
        let status = if i % 11 == 0 { "retry" } else { "ok" };
        PendingRecord {
            timestamp_ns,
            labels,
            line: format!("request {i} {status}"),
        }
    })
}

fn check(snapshot: &WalSnapshot, committed: &[StoredRecord]) {
    for direction in [Direction::Forward, Direction::Backward] {
        let query = |labels: &[(&str, &str)], contains: Option<&str>, limit| {
            let selector = labels.iter().map(|&(k, v)| (k.into(), v.into())).collect();
            QuerySpec::new(selector, contains.map(str::to_owned), direction, limit)
        };
        for spec in [
            query(&[], None, 1),
            query(&[], None, 10).with_time_range(0, 0),
            query(&[], Some("retry"), 500).with_time_range(-5, 5),
            query(&[("service", "svc-3")], None, 129),
            query(&[("zone", "z-0"), ("service", "svc-1")], Some("retry"), 3),
            query(&[("request", "1")], None, 10),
            query(&[("request", "128")], None, 1),
            query(&[("request", "1536")], Some("ok"), 1),
            query(&[("request", "absent")], None, 10),
            query(&[], None, 2).with_time_range(i64::MIN, i64::MIN),
            query(&[], None, 2).with_time_range(i64::MAX, i64::MAX),
        ] {
            let mut expected: Vec<_> = committed.iter().filter(|r| spec.matches(r)).collect();
            expected.sort_by_key(|r| (r.timestamp_ns, r.partition, r.offset));
            // Partition scans always return the chosen subset in ascending order.
            let count = spec.limit.min(expected.len());
            let selected = if direction == Direction::Backward {
                &expected[expected.len() - count..]
            } else {
                &expected[..count]
            };
            let actual = scan_partition(snapshot, &spec).unwrap();
            assert_eq!(actual.len(), count, "{spec:?}");
            for (got, &want) in actual.iter().zip(selected) {
                assert_eq!(got, want, "{spec:?}");
            }
        }
    }
}

#[test]
fn indexed_queries_match_full_sort_across_block_growth_rotation_and_recovery() {
    for high_cardinality in [false, true] {
        compare_snapshots(high_cardinality);
    }
}

fn compare_snapshots(high_cardinality: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, _) = WalWriter::open(dir.path(), 0, SEGMENT_BYTES).unwrap();
    // Exercise both label postings and the high-cardinality fallback.
    let mut input = records().enumerate().map(|(i, mut record)| {
        if !high_cardinality {
            record
                .labels
                .insert("request".into(), (i / 128).to_string());
        }
        record
    });
    let mut all = Vec::new();
    // Pin the first partial block, fill it, then grow and rotate the same file.
    for record in input.by_ref().take(127) {
        all.push(writer.append(record).unwrap().0);
    }
    writer.sync().unwrap();
    let pinned = writer.snapshot();
    for record in input {
        all.push(writer.append(record).unwrap().0);
    }
    writer.sync().unwrap();
    let current = writer.snapshot();
    assert!(current.segments.len() > 1);
    assert!(current.segments[0].committed_len > pinned.segments[0].committed_len);
    check(&pinned, &all[..127]);
    check(&current, &all);
    drop(writer);

    let (reopened, _) = WalWriter::open(dir.path(), 0, SEGMENT_BYTES).unwrap();
    check(&reopened.snapshot(), &all);
}
