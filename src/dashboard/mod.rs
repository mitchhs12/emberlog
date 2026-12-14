//! Embedded, read-only console. Keep completed seconds in a bounded ring.
//! Collect one latency per successful request, regardless of the batch size.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;
use serde_json::Value;

use crate::wal::PublishedWal;

const HISTORY: usize = 300;
const MAX_SAMPLES: usize = 2_048;
const RECENT_SEGMENTS: usize = 48;

#[derive(Default)]
struct Bucket {
    second: u64,
    records: usize,
    requests: usize,
    failures: usize,
    latencies: Vec<u64>,
}

#[derive(Clone, Copy, Serialize)]
struct Sample {
    second: u64,
    records: usize,
    requests: usize,
    failures: usize,
    samples: usize,
    // Per-request latency in microseconds. Never report an idle second as zero latency.
    p50: Option<u64>,
    p95: Option<u64>,
    p99: Option<u64>,
}

impl Bucket {
    fn finish(mut self) -> Sample {
        self.latencies.sort_unstable();
        let samples = self.latencies.len();
        let percentile = |rank: usize| {
            self.latencies
                .get((rank * samples).div_ceil(100).saturating_sub(1))
                .copied()
        };
        Sample {
            second: self.second,
            records: self.records,
            requests: self.requests,
            failures: self.failures,
            samples,
            p50: percentile(50),
            p95: percentile(95),
            p99: percentile(99),
        }
    }
}

#[derive(Default)]
struct History {
    current: Bucket,
    finished: VecDeque<Sample>,
}

impl History {
    fn advance(&mut self, second: u64) {
        if second.saturating_sub(self.current.second) > HISTORY as u64 {
            self.finished.clear();
            self.current = Bucket {
                second: second - HISTORY as u64,
                ..Bucket::default()
            };
        }
        while self.current.second < second {
            if self.finished.len() == HISTORY {
                self.finished.pop_front();
            }
            let next = Bucket {
                second: self.current.second + 1,
                ..Bucket::default()
            };
            self.finished
                .push_back(std::mem::replace(&mut self.current, next).finish());
        }
    }
}

#[derive(Clone)]
pub(crate) struct Monitor {
    start: Instant,
    history: Arc<Mutex<History>>,
}

impl Monitor {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            history: Arc::default(),
        }
    }

    fn history(&self) -> std::sync::MutexGuard<'_, History> {
        let mut history = self
            .history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        history.advance(self.start.elapsed().as_secs());
        history
    }

    pub fn ack(&self, records: usize, elapsed: Duration) {
        let mut history = self.history();
        let bucket = &mut history.current;
        bucket.records += records;
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        if bucket.latencies.len() < MAX_SAMPLES {
            bucket.latencies.push(micros);
        } else {
            bucket.latencies[bucket.requests % MAX_SAMPLES] = micros;
        }
        bucket.requests += 1;
    }

    pub fn failed(&self) {
        self.history().current.failures += 1;
    }

    pub fn response(&self, partitions: &[Partition], cluster: Option<&Value>) -> Response {
        let samples = self.history().finished.clone();
        let data = serde_json::json!({
            "version":env!("CARGO_PKG_VERSION"),
            "uptime":self.start.elapsed().as_secs(),
            "partitions":partitions, "cluster":cluster, "history":samples,
        });
        ([(header::CACHE_CONTROL, "no-store")], Json(data)).into_response()
    }
}

#[derive(Serialize)]
pub(crate) struct Partition {
    id: u16,
    offset: u64,
    bytes: u64,
    segments: usize,
    recent_bytes: Vec<u64>,
    queue: Option<usize>,
    healthy: bool,
}

pub(crate) fn partition(wal: &PublishedWal, queue: Option<usize>, healthy: bool) -> Partition {
    let segments = wal.segment_count();
    let mut recent_bytes = Vec::with_capacity(segments.min(RECENT_SEGMENTS));
    let mut bytes = 0;
    for (index, segment) in wal.segments().enumerate() {
        bytes += segment.committed_len;
        if index >= segments.saturating_sub(RECENT_SEGMENTS) {
            recent_bytes.push(segment.committed_len);
        }
    }
    Partition {
        id: wal.partition,
        offset: wal.next_offset,
        segments,
        bytes,
        recent_bytes,
        queue,
        healthy,
    }
}

fn asset(content_type: &'static str, body: &'static str) -> Response {
    ([
        (header::CONTENT_TYPE, content_type),
        (header::CACHE_CONTROL, "no-cache"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::CONTENT_SECURITY_POLICY, "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'none'"),
    ], body).into_response()
}

pub(crate) fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    let home = || async { asset("text/html; charset=utf-8", include_str!("index.html")) };
    Router::new()
        .route("/dashboard", get(home))
        .route(
            "/dashboard/mark.svg",
            get(|| async { asset("image/svg+xml", include_str!("mark.svg")) }),
        )
        .route("/dashboard/", get(home))
        .route(
            "/dashboard/style.css",
            get(|| async { asset("text/css; charset=utf-8", include_str!("style.css")) }),
        )
        .route(
            "/dashboard/app.js",
            get(|| async { asset("text/javascript; charset=utf-8", include_str!("app.js")) }),
        )
        .route(
            "/dashboard/replay.json",
            get(|| async { asset("application/json", include_str!("replay.json")) }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_samples_distinguish_idle_from_zero_and_expire_after_gaps() {
        let monitor = Monitor::new();
        for i in 0..=MAX_SAMPLES {
            monitor.ack(3, Duration::from_micros(i as u64));
        }
        monitor.failed();
        let mut history = monitor.history();
        let start = history.current.second;
        history.advance(start + 2);
        let point = history.finished[history.finished.len() - 2];
        assert_eq!(point.samples, MAX_SAMPLES);
        assert_eq!(point.requests, MAX_SAMPLES + 1);
        assert_eq!(point.records, 3 * (MAX_SAMPLES + 1));
        assert_eq!(point.failures, 1);
        assert_eq!(
            (point.p50, point.p95, point.p99),
            (Some(1024), Some(1946), Some(2028))
        );
        assert_eq!(history.finished.back().unwrap().p50, None);
        history.advance(start + 100_000);
        assert_eq!(history.finished.len(), HISTORY);
        assert!(history.finished.iter().all(|s| s.requests == 0));
    }
}
