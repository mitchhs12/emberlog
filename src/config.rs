use std::{net::SocketAddr, path::PathBuf, time::Duration};

use clap::Args;

pub const DEFAULT_MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
pub const DEFAULT_MAX_LINE_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_RECORDS_PER_REQUEST: usize = 1_000;
pub const DEFAULT_MAX_LABELS: usize = 32;
pub const DEFAULT_MAX_QUERY_LIMIT: usize = 500;

#[derive(Debug, Clone, Args)]
pub struct ServerConfig {
    /// Address on which the HTTP server listens.
    #[arg(long, env = "EMBERLOG_BIND", default_value = "127.0.0.1:3100")]
    pub bind: SocketAddr,

    /// Directory containing partition WALs.
    #[arg(long, env = "EMBERLOG_DATA_DIR", default_value = "./data")]
    pub data_dir: PathBuf,

    /// Number of stable stream partitions. Do not change for an existing data directory.
    #[arg(long, env = "EMBERLOG_PARTITIONS", default_value_t = 4)]
    pub partitions: usize,

    /// Maximum size of each WAL segment before rotation.
    #[arg(long, env = "EMBERLOG_SEGMENT_BYTES", default_value_t = 16 * 1024 * 1024)]
    pub segment_max_bytes: u64,

    /// Bounded command queue capacity for every partition writer.
    #[arg(long, env = "EMBERLOG_QUEUE_CAPACITY", default_value_t = 128)]
    pub queue_capacity: usize,

    /// Maximum records combined into one fsync group commit.
    #[arg(long, env = "EMBERLOG_BATCH_RECORDS", default_value_t = 512)]
    pub batch_max_records: usize,

    /// Maximum time a writer waits to form a group commit.
    #[arg(long, env = "EMBERLOG_BATCH_DELAY_MS", default_value_t = 2)]
    pub batch_delay_ms: u64,

    /// Maximum accepted HTTP request size.
    #[arg(long, env = "EMBERLOG_MAX_BODY_BYTES", default_value_t = DEFAULT_MAX_BODY_BYTES)]
    pub max_body_bytes: usize,

    /// Fan-out capacity for committed live-tail records.
    #[arg(long, env = "EMBERLOG_TAIL_CAPACITY", default_value_t = 4_096)]
    pub tail_capacity: usize,
}

impl ServerConfig {
    pub fn batch_delay(&self) -> Duration {
        Duration::from_millis(self.batch_delay_ms)
    }

    /// Validates bounds that protect the on-disk format and memory usage.
    ///
    /// # Errors
    ///
    /// Returns an error when a count or capacity is zero, the partition count is
    /// unsupported, or the segment size is too small for normal operation.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.partitions > 0, "partitions must be greater than zero");
        anyhow::ensure!(self.partitions <= 256, "partitions must not exceed 256");
        anyhow::ensure!(
            self.queue_capacity > 0,
            "queue capacity must be greater than zero"
        );
        anyhow::ensure!(
            self.batch_max_records > 0,
            "batch record limit must be greater than zero"
        );
        anyhow::ensure!(
            self.segment_max_bytes >= 64 * 1024,
            "segment size must be at least 64 KiB"
        );
        anyhow::ensure!(
            self.max_body_bytes > 0,
            "maximum body size must be greater than zero"
        );
        anyhow::ensure!(
            self.tail_capacity > 0,
            "tail capacity must be greater than zero"
        );
        Ok(())
    }
}
