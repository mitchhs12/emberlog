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

#[tokio::test]
async fn queries_match_a_full_sort_across_rotations_and_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let config = ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        data_dir: directory.path().to_path_buf(),
        partitions: 2,
        segment_max_bytes: 64 * 1024,
        queue_capacity: 32,
        batch_max_records: 32,
        batch_delay_ms: 0,
        max_body_bytes: 1024 * 1024,
        tail_capacity: 64,
    };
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
