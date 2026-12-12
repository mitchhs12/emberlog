use emberlog::{
    Broker, ServerConfig,
    broker::stable_partition,
    model::{PendingRecord, StoredRecord},
    query::{Direction, LabelSelector, QuerySpec},
};

fn labels_for(partition: usize) -> LabelSelector {
    (0..64)
        .map(|id| LabelSelector::from([("stream".to_owned(), id.to_string())]))
        .find(|labels| stable_partition(labels, 2) == partition)
        .unwrap()
}

fn fixture() -> Vec<PendingRecord> {
    // Two frames per 64 KiB segment. From either end, the winner for limit 1
    // is beyond a segment we can skip. Timestamp 10 spans both partitions.
    let timestamps = [i64::MAX, 10, 10, 10, -20, -10, 60, 90, 10, 10, i64::MIN, 10];
    let mut records = Vec::new();
    for partition in 0..2 {
        let labels = labels_for(partition);
        for (index, timestamp_ns) in timestamps.into_iter().enumerate() {
            let marker = if index % 5 == 0 { "rare" } else { "common" };
            records.push(PendingRecord {
                timestamp_ns,
                labels: labels.clone(),
                line: format!("{marker}-{index} {}", "x".repeat(24 * 1024)),
            });
        }
    }
    records
}

fn key(record: &StoredRecord) -> (i64, u16, u64) {
    (record.timestamp_ns, record.partition, record.offset)
}

async fn compare_queries(broker: &Broker, all: &[StoredRecord]) {
    for partition in broker.partition_statuses() {
        assert_eq!(partition.segments, 6);
    }
    for direction in [Direction::Forward, Direction::Backward] {
        let unfiltered = |limit| QuerySpec::new(LabelSelector::new(), None, direction, limit);
        for spec in [
            unfiltered(1),
            unfiltered(10),
            unfiltered(3).with_time_range(10, 10),
            unfiltered(20).with_time_range(-10, 60),
            QuerySpec::new(labels_for(1), Some("rare".to_owned()), direction, 2),
            QuerySpec::new(labels_for(0), Some("rare".to_owned()), direction, 10),
            QuerySpec::new(
                LabelSelector::new(),
                Some("absent".to_owned()),
                direction,
                1,
            ),
        ] {
            // Sort all committed records globally, independent of segment
            // metadata, partition heaps and the broker's incremental merge.
            let mut expected: Vec<_> = all.iter().filter(|record| spec.matches(record)).collect();
            expected.sort_by_key(|record| key(record));
            if direction == Direction::Backward {
                expected.reverse();
            }
            expected.truncate(spec.limit);

            let actual = broker.query(spec.clone()).await.unwrap();
            assert_eq!(actual.len(), expected.len(), "{spec:?}");
            for (got, want) in actual.iter().zip(expected) {
                assert_eq!(key(got), key(want), "{spec:?}");
                assert!(
                    got == want,
                    "record mismatch for {:?} in {spec:?}",
                    key(want)
                );
            }
        }
    }
}

fn config(directory: &tempfile::TempDir, partitions: usize, tail_capacity: usize) -> ServerConfig {
    ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        data_dir: directory.path().to_path_buf(),
        partitions,
        segment_max_bytes: 64 * 1024,
        queue_capacity: 32,
        batch_max_records: 32,
        batch_delay_ms: 0,
        max_body_bytes: 1024 * 1024,
        tail_capacity,
    }
}

#[tokio::test]
async fn queries_match_a_full_sort_across_rotations_and_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory, 2, 64);
    let broker = Broker::open(&config).unwrap();
    let mut tail = broker.subscribe();
    let records = fixture();
    let count = records.len();
    broker.append(records).await.unwrap();
    let all: Vec<_> = (0..count).map(|_| tail.try_recv().unwrap()).collect();
    compare_queries(&broker, &all).await;
    broker.shutdown().await.unwrap();

    let reopened = Broker::open(&config).unwrap();
    compare_queries(&reopened, &all).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_reads_see_whole_partition_batches_despite_a_lagging_tail() {
    const BATCH: u64 = 128;
    const BATCHES: u64 = 12;
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory, 1, 8);
    let broker = Broker::open(&config).unwrap();
    let mut slow = broker.subscribe();
    let labels = labels_for(0);
    let spec = QuerySpec::new(labels.clone(), None, Direction::Backward, 10);
    for batch in 0..BATCHES {
        let before = batch * BATCH;
        let input = (before..before + BATCH)
            .map(|i| PendingRecord {
                timestamp_ns: i64::try_from(i).unwrap(),
                labels: labels.clone(),
                line: format!("row {i}"),
            })
            .collect();
        // A single partition publishes one snapshot per sync. Depending on
        // scheduling, the query may capture the view before or after this append.
        let (ack, read) = tokio::join!(broker.append(input), broker.query(spec.clone()));
        assert_eq!(ack.unwrap().last().unwrap().offset, before + BATCH - 1);
        let rows = read.unwrap();
        if rows.is_empty() {
            assert_eq!(batch, 0);
            continue;
        }
        let end = rows[0].offset + 1;
        assert!(end == before || end == before + BATCH);
        assert_eq!(rows.len(), 10);
        for (row, offset) in rows.iter().zip((0..end).rev()) {
            assert_eq!(row.offset, offset);
            assert_eq!(row.line, format!("row {offset}"));
        }
    }
    let total = BATCH * BATCHES;
    assert!(broker.partition_statuses()[0].segments > 1);
    assert_eq!(broker.query(spec).await.unwrap()[0].offset, total - 1);
    assert_eq!(
        slow.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(
            total - 8
        ))
    );
    assert_eq!(slow.try_recv().unwrap().offset, total - 8);
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_rotation_keeps_unacknowledged_frames_out_of_the_published_index() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory, 1, 8);
    let broker = Broker::open(&config).unwrap();
    let record = |timestamp_ns, bytes| PendingRecord {
        timestamp_ns,
        labels: labels_for(0),
        line: "x".repeat(bytes),
    };
    let query = QuerySpec::new(labels_for(0), None, Direction::Forward, 10);
    broker.append(vec![record(1, 64)]).await.unwrap();
    let acknowledged = broker.query(query.clone()).await.unwrap();
    assert_eq!(acknowledged.len(), 1);
    let mut tail = broker.subscribe();

    // The second frame fits. Appending the third forces an exclusive create
    // at offset two, which fails because the next segment already exists.
    let next = directory
        .path()
        .join("partition-0000/segment-00000000000000000002.wal");
    std::fs::File::create_new(next).unwrap();
    let batch = vec![record(2, 32 * 1024), record(3, 32 * 1024)];
    assert!(broker.append(batch).await.is_err());
    assert_eq!(broker.query(query.clone()).await.unwrap(), acknowledged);
    assert_eq!(
        tail.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    );
    assert!(broker.append(vec![record(4, 64)]).await.is_err());
    assert!(broker.shutdown().await.is_err());
    assert!(!broker.partition_statuses()[0].healthy);

    // Recovery can legitimately find a complete, unacknowledged frame.
    let reopened = Broker::open(&config).unwrap();
    let after = reopened.query(query).await.unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0], acknowledged[0]);
    assert_eq!((after[1].offset, after[1].timestamp_ns), (1, 2));
    assert_eq!(
        reopened.append(vec![record(5, 64)]).await.unwrap()[0].offset,
        2
    );
    reopened.shutdown().await.unwrap();
}
