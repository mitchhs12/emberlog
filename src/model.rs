use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

pub const RECORD_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendRequest {
    pub records: Vec<AppendRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendRecord {
    #[serde(default)]
    pub timestamp_ns: Option<i64>,
    pub labels: BTreeMap<String, String>,
    pub line: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingRecord {
    pub timestamp_ns: i64,
    pub labels: BTreeMap<String, String>,
    pub line: String,
}

impl From<AppendRecord> for PendingRecord {
    fn from(value: AppendRecord) -> Self {
        Self {
            timestamp_ns: value.timestamp_ns.unwrap_or_else(now_ns),
            labels: value.labels,
            line: value.line,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredRecord {
    pub version: u16,
    pub partition: u16,
    pub offset: u64,
    pub timestamp_ns: i64,
    pub ingested_at_ns: i64,
    pub labels: BTreeMap<String, String>,
    pub line: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordPosition {
    pub partition: u16,
    pub offset: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexedPosition {
    #[serde(skip)]
    pub request_index: usize,
    #[serde(flatten)]
    pub position: RecordPosition,
}

#[derive(Debug, Clone, Serialize)]
pub struct AppendResponse {
    pub accepted: usize,
    pub durability: &'static str,
    pub positions: Vec<RecordPosition>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LokiPushRequest {
    pub streams: Vec<LokiPushStream>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LokiPushStream {
    pub stream: BTreeMap<String, String>,
    pub values: Vec<Vec<serde_json::Value>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryResponse {
    pub records: Vec<StoredRecord>,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct PartitionStatus {
    pub partition: u16,
    pub next_offset: u64,
    pub segments: usize,
    pub queue_depth: usize,
    pub healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
    pub partitions: Vec<PartitionStatus>,
}

pub fn now_ns() -> i64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    i64::try_from(nanos).unwrap_or(i64::MAX)
}
