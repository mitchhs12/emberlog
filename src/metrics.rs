use std::time::Duration;

use prometheus::{
    Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder, exponential_buckets,
};

pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Pre-registered handles keep label lookups out of the commit path.
#[derive(Debug, Clone)]
pub(crate) struct WriterTimings {
    pub queue_wait: Histogram,
    pub collection: Histogram,
    pub wal_append: Histogram,
    pub publish: Histogram,
}

impl WriterTimings {
    fn new(registry: &Registry) -> prometheus::Result<Self> {
        let stage = |name: &str, help: &str| -> prometheus::Result<Histogram> {
            // Align with the fsync buckets and extend them down to 1.5625 µs.
            let buckets = exponential_buckets(0.000_1 / 64.0, 2.0, 23)?;
            let histogram = Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets))?;
            registry.register(Box::new(histogram.clone()))?;
            Ok(histogram)
        };
        Ok(Self {
            queue_wait: stage(
                "writer_queue_wait_seconds",
                "Time from enqueue to dequeue of the first command in a committed partition batch.",
            )?,
            collection: stage(
                "writer_collection_seconds",
                "Time collecting commands after dequeuing the first command in a committed batch.",
            )?,
            wal_append: stage(
                "writer_wal_append_seconds",
                "Time encoding, writing and indexing a committed batch, including segment rotation.",
            )?,
            publish: stage(
                "writer_publish_seconds",
                "Time publishing a synced batch to metrics, readers and live subscribers before acknowledgement.",
            )?,
        })
    }
}

/// Application metrics backed by an isolated, non-global Prometheus registry.
#[derive(Debug, Clone)]
pub struct Metrics {
    registry: Registry,
    pub(crate) writer: WriterTimings,
    pub ingest_requests_total: IntCounterVec,
    pub query_requests_total: IntCounterVec,
    pub query_frames_scanned_total: IntCounter,
    pub query_segments_scanned_total: IntCounter,
    pub query_segments_skipped_total: IntCounter,
    pub backpressure_rejections_total: IntCounter,
    pub records_ingested_total: IntCounter,
    pub recovered_records_total: IntCounter,
    pub wal_bytes_written_total: IntCounter,
    pub wal_fsync_duration_seconds: Histogram,
    pub writer_queue_depth: IntGaugeVec,
    pub partition_next_offset: IntGaugeVec,
    pub recovery_truncated_bytes_total: IntCounter,
    pub tail_subscribers: IntGauge,
    pub tail_lagged_total: IntCounter,
}

impl Metrics {
    /// Creates a fresh metrics registry for one broker process.
    ///
    /// # Errors
    ///
    /// Returns a Prometheus descriptor or registration error if a static metric
    /// definition is invalid.
    pub fn new(partitions: usize) -> prometheus::Result<Self> {
        let registry = Registry::new_custom(Some("emberlog".to_owned()), None)?;

        let ingest_requests_total = IntCounterVec::new(
            Opts::new("ingest_requests_total", "Ingest HTTP requests by status."),
            &["status"],
        )?;
        let query_requests_total = IntCounterVec::new(
            Opts::new("query_requests_total", "Query HTTP requests by status."),
            &["status"],
        )?;
        let query_frames_scanned_total = IntCounter::new(
            "query_frames_scanned_total",
            "WAL frames decoded by successful queries, including unmatched records.",
        )?;
        let query_segments_scanned_total = IntCounter::new(
            "query_segments_scanned_total",
            "WAL segments scanned by successful queries.",
        )?;
        let query_segments_skipped_total = IntCounter::new(
            "query_segments_skipped_total",
            "WAL segments skipped using time or label indexes by successful queries.",
        )?;
        let backpressure_rejections_total = IntCounter::new(
            "backpressure_rejections_total",
            "Ingest requests rejected because a writer queue was full.",
        )?;
        let records_ingested_total = IntCounter::new(
            "records_ingested_total",
            "Records durably committed to partition WALs.",
        )?;
        let recovered_records_total = IntCounter::new(
            "recovered_records_total",
            "Complete records recovered from WAL segments during startup.",
        )?;
        let wal_bytes_written_total = IntCounter::new(
            "wal_bytes_written_total",
            "Bytes written to WAL segment files, including frame overhead.",
        )?;
        let wal_fsync_duration_seconds = Histogram::with_opts(
            HistogramOpts::new(
                "wal_fsync_duration_seconds",
                "Time spent synchronizing group commits to durable storage.",
            )
            .buckets(exponential_buckets(0.000_1, 2.0, 17)?),
        )?;
        let writer_queue_depth = IntGaugeVec::new(
            Opts::new(
                "writer_queue_depth",
                "Commands waiting in each bounded partition writer queue.",
            ),
            &["partition"],
        )?;
        let partition_next_offset = IntGaugeVec::new(
            Opts::new(
                "partition_next_offset",
                "Next offset that will be assigned in each partition.",
            ),
            &["partition"],
        )?;
        let recovery_truncated_bytes_total = IntCounter::new(
            "recovery_truncated_bytes_total",
            "Incomplete trailing WAL bytes removed during startup recovery.",
        )?;
        let tail_subscribers = IntGauge::new(
            "tail_subscribers",
            "Clients currently connected to the live-tail endpoint.",
        )?;
        let tail_lagged_total = IntCounter::new(
            "tail_lagged_total",
            "Live-tail records skipped by subscribers that fell behind.",
        )?;

        let metrics = Self {
            writer: WriterTimings::new(&registry)?,
            registry,
            ingest_requests_total,
            query_requests_total,
            query_frames_scanned_total,
            query_segments_scanned_total,
            query_segments_skipped_total,
            backpressure_rejections_total,
            records_ingested_total,
            recovered_records_total,
            wal_bytes_written_total,
            wal_fsync_duration_seconds,
            writer_queue_depth,
            partition_next_offset,
            recovery_truncated_bytes_total,
            tail_subscribers,
            tail_lagged_total,
        };

        metrics.register_collectors()?;

        for partition in 0..partitions {
            let partition = u16::try_from(partition).unwrap_or(u16::MAX);
            metrics.set_queue_depth(partition, 0);
            metrics.set_next_offset(partition, 0);
        }

        Ok(metrics)
    }

    fn register_collectors(&self) -> prometheus::Result<()> {
        let registry = &self.registry;
        registry.register(Box::new(self.ingest_requests_total.clone()))?;
        registry.register(Box::new(self.query_requests_total.clone()))?;
        registry.register(Box::new(self.query_frames_scanned_total.clone()))?;
        registry.register(Box::new(self.query_segments_scanned_total.clone()))?;
        registry.register(Box::new(self.query_segments_skipped_total.clone()))?;
        registry.register(Box::new(self.backpressure_rejections_total.clone()))?;
        registry.register(Box::new(self.records_ingested_total.clone()))?;
        registry.register(Box::new(self.recovered_records_total.clone()))?;
        registry.register(Box::new(self.wal_bytes_written_total.clone()))?;
        registry.register(Box::new(self.wal_fsync_duration_seconds.clone()))?;
        registry.register(Box::new(self.writer_queue_depth.clone()))?;
        registry.register(Box::new(self.partition_next_offset.clone()))?;
        registry.register(Box::new(self.recovery_truncated_bytes_total.clone()))?;
        registry.register(Box::new(self.tail_subscribers.clone()))?;
        registry.register(Box::new(self.tail_lagged_total.clone()))?;
        Ok(())
    }

    /// Records one ingest request.
    /// `status` should come from a small fixed vocabulary such as `success`,
    /// `invalid`, `backpressure`, or `error`.
    pub fn observe_ingest(&self, status: &str, _records: usize) {
        self.ingest_requests_total
            .with_label_values(&[status])
            .inc();
    }

    pub fn observe_query(&self, status: &str) {
        self.query_requests_total.with_label_values(&[status]).inc();
    }

    /// Adds the totals across all partitions once per successful query.
    pub fn add_query_scan(&self, frames: u64, scanned: u64, skipped: u64) {
        self.query_frames_scanned_total.inc_by(frames);
        self.query_segments_scanned_total.inc_by(scanned);
        self.query_segments_skipped_total.inc_by(skipped);
    }

    pub fn inc_backpressure(&self) {
        self.backpressure_rejections_total.inc();
    }

    pub fn add_wal_bytes(&self, bytes: u64) {
        self.wal_bytes_written_total.inc_by(bytes);
    }

    pub fn add_ingested_records(&self, records: u64) {
        self.records_ingested_total.inc_by(records);
    }

    pub fn add_recovered_records(&self, records: u64) {
        self.recovered_records_total.inc_by(records);
    }

    pub fn observe_fsync(&self, duration: Duration) {
        self.wal_fsync_duration_seconds
            .observe(duration.as_secs_f64());
    }

    pub fn set_queue_depth(&self, partition: u16, depth: usize) {
        self.writer_queue_depth
            .with_label_values(&[&partition.to_string()])
            .set(saturating_i64(depth));
    }

    pub fn set_next_offset(&self, partition: u16, next_offset: u64) {
        self.partition_next_offset
            .with_label_values(&[&partition.to_string()])
            .set(i64::try_from(next_offset).unwrap_or(i64::MAX));
    }

    pub fn add_recovery_truncated(&self, bytes: u64) {
        self.recovery_truncated_bytes_total.inc_by(bytes);
    }

    pub fn inc_tail_subscribers(&self) {
        self.tail_subscribers.inc();
    }

    pub fn dec_tail_subscribers(&self) {
        self.tail_subscribers.dec();
    }

    pub fn add_tail_lagged(&self, records: u64) {
        self.tail_lagged_total.inc_by(records);
    }

    /// Encodes the isolated registry in Prometheus text exposition format.
    ///
    /// # Errors
    ///
    /// Returns an encoding error if a gathered metric cannot be rendered.
    pub fn encode(&self) -> prometheus::Result<String> {
        TextEncoder::new().encode_to_string(&self.registry.gather())
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

fn saturating_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_only_the_custom_registry_with_emberlog_prefixes() {
        let metrics = Metrics::new(4).unwrap();
        metrics.observe_ingest("success", 0);
        metrics.add_ingested_records(3);
        metrics.add_recovered_records(2);
        metrics.observe_query("success");
        metrics.add_query_scan(128, 4, 12);
        metrics.inc_backpressure();
        metrics.add_wal_bytes(512);
        metrics.observe_fsync(Duration::from_millis(2));
        metrics.set_queue_depth(2, 7);
        metrics.set_next_offset(2, 42);
        metrics.add_recovery_truncated(9);
        metrics.inc_tail_subscribers();
        metrics.add_tail_lagged(4);

        let encoded = metrics.encode().unwrap();
        assert!(encoded.contains("emberlog_ingest_requests_total{status=\"success\"} 1"));
        assert!(encoded.contains("emberlog_query_frames_scanned_total 128"));
        assert!(encoded.contains("emberlog_query_segments_scanned_total 4"));
        assert!(encoded.contains("emberlog_query_segments_skipped_total 12"));
        assert!(encoded.contains("emberlog_records_ingested_total 3"));
        assert!(encoded.contains("emberlog_recovered_records_total 2"));
        assert!(encoded.contains("emberlog_backpressure_rejections_total 1"));
        assert!(encoded.contains("emberlog_wal_bytes_written_total 512"));
        assert!(encoded.contains("emberlog_wal_fsync_duration_seconds_count 1"));
        assert!(encoded.contains("emberlog_writer_queue_depth{partition=\"2\"} 7"));
        assert!(encoded.contains("emberlog_partition_next_offset{partition=\"2\"} 42"));
        assert!(encoded.contains("emberlog_recovery_truncated_bytes_total 9"));
        assert!(encoded.contains("emberlog_tail_subscribers 1"));
        assert!(encoded.contains("emberlog_tail_lagged_total 4"));
    }

    #[test]
    fn cloned_handles_share_collectors() {
        let metrics = Metrics::new(1).unwrap();
        let clone = metrics.clone();
        clone.observe_ingest("error", 0);

        let encoded = metrics.encode().unwrap();
        assert!(encoded.contains("emberlog_ingest_requests_total{status=\"error\"} 1"));
    }
}
