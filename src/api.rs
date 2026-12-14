use std::{collections::BTreeMap, convert::Infallible, sync::Arc};

use async_stream::stream;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Query, State, rejection::JsonRejection},
    http::{HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tower_http::trace::TraceLayer;
use tracing::warn;

use crate::{
    broker::{Broker, BrokerError},
    config::{
        DEFAULT_MAX_LABELS, DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_QUERY_LIMIT,
        DEFAULT_MAX_RECORDS_PER_REQUEST, ServerConfig,
    },
    metrics::{CONTENT_TYPE, Metrics},
    model::{
        AppendRecord, AppendRequest, AppendResponse, HealthResponse, LokiPushRequest,
        PartitionStatus, PendingRecord,
    },
    query::{Direction, QuerySpec, parse_selector},
    read::{Page, Paging, Read},
};

#[derive(Clone)]
pub struct AppState {
    pub broker: Broker,
    max_body_bytes: usize,
    monitor: crate::dashboard::Monitor,
    stopping: tokio::sync::watch::Sender<bool>,
}

impl AppState {
    pub fn new(broker: Broker, config: &ServerConfig) -> Self {
        Self {
            broker,
            max_body_bytes: config.max_body_bytes,
            monitor: crate::dashboard::Monitor::new(),
            stopping: tokio::sync::watch::channel(false).0,
        }
    }

    /// End long-lived tails before waiting for the HTTP server to drain.
    pub fn stop_streams(&self) {
        self.stopping.send_replace(true);
    }
}

pub fn router(state: AppState) -> Router {
    let max_body_bytes = state.max_body_bytes;
    Router::new()
        .route("/", get(index))
        .merge(crate::dashboard::routes())
        .route("/dashboard/data", get(dashboard_data))
        .route("/v1/records", post(append_records).get(query_records))
        .route("/v1/replay", get(replay))
        .route("/v1/tail", get(tail_records))
        .route("/v1/partitions", get(partitions))
        .route("/loki/api/v1/push", post(loki_push))
        .route("/loki/api/v1/query_range", get(loki_query_range))
        .route("/healthz", get(health))
        .route("/readyz", get(readiness))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(TraceLayer::new_for_http())
        .with_state(Arc::new(state))
}

async fn dashboard_data(State(state): State<Arc<AppState>>) -> Response {
    state
        .monitor
        .response(&state.broker.dashboard_partitions(), None)
}

async fn index() -> Json<Value> {
    Json(json!({
        "name": "EmberLog",
        "version": env!("CARGO_PKG_VERSION"),
        "description": "A crash-safe, partitioned log broker with a Loki-compatible JSON API",
        "endpoints": {
            "ingest": ["POST /v1/records", "POST /loki/api/v1/push"],
            "query": ["GET /v1/records", "GET /v1/replay", "GET /loki/api/v1/query_range"],
            "tail": "GET /v1/tail",
            "dashboard": "/dashboard",
            "operations": ["GET /v1/partitions", "GET /healthz", "GET /readyz", "GET /metrics"]
        }
    }))
}

async fn append_records(
    State(state): State<Arc<AppState>>,
    payload: Result<Json<AppendRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<AppendResponse>), ApiError> {
    let Json(payload) = payload.map_err(|error| ApiError::json_rejection(&error))?;
    let records = validate_native_records(payload.records).inspect_err(|_| {
        state.broker.metrics().observe_ingest("invalid", 0);
    })?;
    let accepted = records.len();
    let started = std::time::Instant::now();
    let positions = state.broker.append(records).await.map_err(|error| {
        state.monitor.failed();
        observe_broker_ingest_error(state.broker.metrics(), &error);
        ApiError::from_broker(error)
    })?;
    state.monitor.ack(accepted, started.elapsed());
    state.broker.metrics().observe_ingest("success", 0);

    Ok((
        StatusCode::CREATED,
        Json(AppendResponse {
            accepted,
            durability: "fsync",
            positions,
        }),
    ))
}

async fn loki_push(
    State(state): State<Arc<AppState>>,
    payload: Result<Json<LokiPushRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let Json(payload) = payload.map_err(|error| ApiError::json_rejection(&error))?;
    let records = validate_loki_push(payload).inspect_err(|_| {
        state.broker.metrics().observe_ingest("invalid", 0);
    })?;
    let accepted = records.len();
    let started = std::time::Instant::now();
    state.broker.append(records).await.map_err(|error| {
        state.monitor.failed();
        observe_broker_ingest_error(state.broker.metrics(), &error);
        ApiError::from_broker(error)
    })?;
    state.monitor.ack(accepted, started.elapsed());
    state.broker.metrics().observe_ingest("success", 0);
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
pub(crate) struct NativeQueryParams {
    #[serde(default = "empty_selector")]
    selector: String,
    #[serde(default = "minimum_timestamp")]
    start: i64,
    #[serde(default = "maximum_timestamp")]
    end: i64,
    #[serde(default = "default_query_limit")]
    limit: usize,
    contains: Option<String>,
    #[serde(default)]
    direction: Direction,
    #[serde(default)]
    paginate: bool,
    cursor: Option<String>,
}

impl NativeQueryParams {
    pub(crate) fn into_read(self) -> Result<Read, ApiError> {
        let paging = match self.cursor {
            Some(token) => Paging::After(token),
            None if self.paginate => Paging::First,
            None => Paging::Once,
        };
        let spec = query_spec(
            &self.selector,
            self.start,
            self.end,
            self.limit,
            self.contains,
            self.direction,
        )?;
        Ok(Read::Search(spec, paging))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReplayParams {
    partition: u16,
    #[serde(default)]
    offset: u64,
    until: Option<u64>,
    #[serde(default = "default_query_limit")]
    limit: usize,
}

impl ReplayParams {
    pub(crate) fn into_read(self) -> Result<Read, ApiError> {
        validate_limit(self.limit)?;
        Ok(Read::Replay {
            partition: self.partition,
            offset: self.offset,
            until: self.until,
            limit: self.limit,
        })
    }
}

async fn replay(
    State(state): State<Arc<AppState>>,
    Query(params): Query<ReplayParams>,
) -> Result<Json<Page>, ApiError> {
    state
        .broker
        .read(params.into_read()?)
        .await
        .map(Json)
        .map_err(ApiError::from_broker)
}

async fn query_records(
    State(state): State<Arc<AppState>>,
    Query(params): Query<NativeQueryParams>,
) -> Result<Json<Page>, ApiError> {
    state
        .broker
        .read(params.into_read()?)
        .await
        .map(Json)
        .map_err(ApiError::from_broker)
}

#[derive(Debug, Deserialize)]
struct LokiQueryParams {
    query: String,
    #[serde(default = "minimum_timestamp")]
    start: i64,
    #[serde(default = "maximum_timestamp")]
    end: i64,
    #[serde(default = "default_query_limit")]
    limit: usize,
    #[serde(default)]
    direction: Direction,
}

#[derive(Debug, Serialize)]
struct LokiResultStream {
    stream: BTreeMap<String, String>,
    values: Vec<[String; 2]>,
}

async fn loki_query_range(
    State(state): State<Arc<AppState>>,
    Query(params): Query<LokiQueryParams>,
) -> Result<Json<Value>, ApiError> {
    let (selector, contains) = split_loki_query(&params.query)?;
    let spec = query_spec(
        selector,
        params.start,
        params.end,
        params.limit,
        contains,
        params.direction,
    )?;
    let records = state
        .broker
        .query(spec)
        .await
        .map_err(ApiError::from_broker)?;

    let mut grouped: BTreeMap<String, LokiResultStream> = BTreeMap::new();
    for record in records {
        let key = serde_json::to_string(&record.labels)
            .map_err(|error| ApiError::internal(error.to_string()))?;
        grouped
            .entry(key)
            .or_insert_with(|| LokiResultStream {
                stream: record.labels.clone(),
                values: Vec::new(),
            })
            .values
            .push([record.timestamp_ns.to_string(), record.line]);
    }

    Ok(Json(json!({
        "status": "success",
        "data": {
            "resultType": "streams",
            "result": grouped.into_values().collect::<Vec<_>>()
        }
    })))
}

#[derive(Debug, Deserialize)]
pub(crate) struct TailParams {
    #[serde(default = "empty_selector")]
    selector: String,
    contains: Option<String>,
}

async fn tail_records(
    State(state): State<Arc<AppState>>,
    Query(params): Query<TailParams>,
) -> Result<Response, ApiError> {
    tail_response(
        params,
        state.broker.subscribe(),
        Some(state.broker.metrics().clone()),
        state.stopping.subscribe(),
        || true,
    )
}

pub(crate) fn tail_response(
    params: TailParams,
    mut receiver: tokio::sync::broadcast::Receiver<crate::model::StoredRecord>,
    metrics: Option<Metrics>,
    mut stopping: tokio::sync::watch::Receiver<bool>,
    active: impl Fn() -> bool + Send + 'static,
) -> Result<Response, ApiError> {
    let selector = parse_selector(&params.selector)
        .map_err(|error| ApiError::invalid("invalid_selector", error.to_string()))?;
    let spec = QuerySpec {
        selector,
        contains: params.contains,
        start_ns: i64::MIN,
        end_ns: i64::MAX,
        limit: 1,
        direction: Direction::Forward,
    };
    let guard = metrics.as_ref().map(|metrics| {
        metrics.inc_tail_subscribers();
        TailSubscriberGuard(metrics.clone())
    });

    let events = stream! {
        let _guard = guard;
        while !*stopping.borrow() {
            let event = tokio::select! {
                biased;
                _ = stopping.changed() => break,
                record = receiver.recv() => record,
                () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
                    if !active() {break;}
                    continue;
                }
            };
            if !active() { break; }
            match event {
                Ok(record) if spec.matches(&record) => {
                    match serde_json::to_string(&record) {
                        Ok(data) => yield Ok::<_, Infallible>(Event::default()
                            .event("record")
                            .id(format!("{}:{}", record.partition, record.offset))
                            .data(data)),
                        Err(error) => {
                            warn!(%error, "failed to serialize a live-tail record");
                            break;
                        }
                    }
                }
                Ok(_) => {}
                Err(broadcast_error @ tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let tokio::sync::broadcast::error::RecvError::Lagged(skipped) = broadcast_error else {
                        unreachable!()
                    };
                    if let Some(metrics) = &metrics {
                        metrics.add_tail_lagged(skipped);
                    }
                    yield Ok::<_, Infallible>(Event::default()
                        .event("lagged")
                        .data(json!({"skipped": skipped, "hint": "query the HTTP API to fill the gap"}).to_string()));
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Ok(Sse::<_>::new(events)
        .keep_alive(
            KeepAlive::new()
                .interval(std::time::Duration::from_secs(15))
                .text("keep-alive"),
        )
        .into_response())
}

async fn partitions(State(state): State<Arc<AppState>>) -> Json<Vec<PartitionStatus>> {
    Json(state.broker.partition_statuses())
}

async fn health(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "live",
        version: env!("CARGO_PKG_VERSION"),
        partitions: state.broker.partition_statuses(),
    })
}

async fn readiness(State(state): State<Arc<AppState>>) -> Response {
    let ready = state.broker.is_ready();
    let response = HealthResponse {
        status: if ready { "ready" } else { "not_ready" },
        version: env!("CARGO_PKG_VERSION"),
        partitions: state.broker.partition_statuses(),
    };
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(response),
    )
        .into_response()
}

async fn metrics(State(state): State<Arc<AppState>>) -> Result<Response, ApiError> {
    let body = state
        .broker
        .metrics()
        .encode()
        .map_err(|error| ApiError::internal(error.to_string()))?;
    Ok(([(header::CONTENT_TYPE, CONTENT_TYPE)], body).into_response())
}

pub(crate) fn validate_native_records(
    records: Vec<AppendRecord>,
) -> Result<Vec<PendingRecord>, ApiError> {
    if records.is_empty() {
        return Err(ApiError::invalid(
            "empty_batch",
            "records must not be empty",
        ));
    }
    if records.len() > DEFAULT_MAX_RECORDS_PER_REQUEST {
        return Err(ApiError::invalid(
            "batch_too_large",
            format!("a request may contain at most {DEFAULT_MAX_RECORDS_PER_REQUEST} records"),
        ));
    }

    records
        .into_iter()
        .enumerate()
        .map(|(index, record)| {
            validate_record(&record.labels, &record.line)
                .map_err(|error| error.with_context(format!("record {index}")))?;
            Ok(record.into())
        })
        .collect()
}

fn validate_loki_push(payload: LokiPushRequest) -> Result<Vec<PendingRecord>, ApiError> {
    if payload.streams.is_empty() {
        return Err(ApiError::invalid(
            "empty_batch",
            "streams must not be empty",
        ));
    }

    let mut records = Vec::new();
    for (stream_index, stream) in payload.streams.into_iter().enumerate() {
        if stream.values.is_empty() {
            return Err(ApiError::invalid(
                "empty_stream",
                format!("stream {stream_index} has no values"),
            ));
        }
        for (value_index, value) in stream.values.into_iter().enumerate() {
            if records.len() == DEFAULT_MAX_RECORDS_PER_REQUEST {
                return Err(ApiError::invalid(
                    "batch_too_large",
                    format!(
                        "a request may contain at most {DEFAULT_MAX_RECORDS_PER_REQUEST} records"
                    ),
                ));
            }
            if value.len() != 2 {
                return Err(ApiError::invalid(
                    "unsupported_loki_value",
                    format!(
                        "stream {stream_index} value {value_index} must contain exactly a timestamp and line; structured metadata is not supported"
                    ),
                ));
            }
            let timestamp = value[0].as_str().ok_or_else(|| {
                ApiError::invalid(
                    "invalid_timestamp",
                    format!("stream {stream_index} value {value_index} timestamp must be a string"),
                )
            })?;
            let timestamp_ns = timestamp.parse::<i64>().map_err(|_| {
                ApiError::invalid(
                    "invalid_timestamp",
                    format!("stream {stream_index} value {value_index} timestamp is not an i64 nanosecond value"),
                )
            })?;
            let line = value[1].as_str().ok_or_else(|| {
                ApiError::invalid(
                    "invalid_line",
                    format!("stream {stream_index} value {value_index} line must be a string"),
                )
            })?;
            validate_record(&stream.stream, line).map_err(|error| {
                error.with_context(format!("stream {stream_index} value {value_index}"))
            })?;
            records.push(PendingRecord {
                timestamp_ns,
                labels: stream.stream.clone(),
                line: line.to_owned(),
            });
        }
    }
    Ok(records)
}

fn validate_record(labels: &BTreeMap<String, String>, line: &str) -> Result<(), ApiError> {
    if labels.is_empty() {
        return Err(ApiError::invalid(
            "missing_labels",
            "a record needs at least one label",
        ));
    }
    if labels.len() > DEFAULT_MAX_LABELS {
        return Err(ApiError::invalid(
            "too_many_labels",
            format!("a record may contain at most {DEFAULT_MAX_LABELS} labels"),
        ));
    }
    if line.len() > DEFAULT_MAX_LINE_BYTES {
        return Err(ApiError::invalid(
            "line_too_large",
            format!("a line may contain at most {DEFAULT_MAX_LINE_BYTES} UTF-8 bytes"),
        ));
    }
    for (key, value) in labels {
        if !valid_label_name(key) {
            return Err(ApiError::invalid(
                "invalid_label_name",
                format!(
                    "label name `{key}` must match [A-Za-z_][A-Za-z0-9_]* and be at most 128 bytes"
                ),
            ));
        }
        if value.len() > 512 {
            return Err(ApiError::invalid(
                "label_value_too_large",
                format!("label `{key}` exceeds 512 UTF-8 bytes"),
            ));
        }
    }
    Ok(())
}

fn valid_label_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    name.len() <= 128
        && (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn validate_limit(limit: usize) -> Result<(), ApiError> {
    if limit == 0 || limit > DEFAULT_MAX_QUERY_LIMIT {
        return Err(ApiError::invalid(
            "invalid_limit",
            format!("limit must be between 1 and {DEFAULT_MAX_QUERY_LIMIT}"),
        ));
    }
    Ok(())
}

fn query_spec(
    selector: &str,
    start_ns: i64,
    end_ns: i64,
    limit: usize,
    contains: Option<String>,
    direction: Direction,
) -> Result<QuerySpec, ApiError> {
    if start_ns > end_ns {
        return Err(ApiError::invalid(
            "invalid_range",
            "start must not be greater than end",
        ));
    }
    validate_limit(limit)?;
    if contains.as_ref().is_some_and(|value| value.len() > 1_024) {
        return Err(ApiError::invalid(
            "contains_too_large",
            "contains may not exceed 1024 UTF-8 bytes",
        ));
    }
    let selector = parse_selector(selector)
        .map_err(|error| ApiError::invalid("invalid_selector", error.to_string()))?;
    Ok(QuerySpec {
        selector,
        contains,
        start_ns,
        end_ns,
        direction,
        limit,
    })
}

fn split_loki_query(query: &str) -> Result<(&str, Option<String>), ApiError> {
    let Some(operator) = find_line_filter_operator(query) else {
        return Ok((query.trim(), None));
    };
    let selector = &query[..operator];
    let filter = &query[operator + 2..];
    let contains: String = serde_json::from_str(filter.trim()).map_err(|error| {
        ApiError::invalid(
            "invalid_line_filter",
            format!("line filter must be a quoted string: {error}"),
        )
    })?;
    Ok((selector.trim(), Some(contains)))
}

fn find_line_filter_operator(query: &str) -> Option<usize> {
    let bytes = query.as_bytes();
    let mut in_quotes = false;
    let mut escaped = false;
    let mut brace_depth = 0_usize;

    for (index, byte) in bytes.iter().copied().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_quotes = false;
            }
            continue;
        }

        match byte {
            b'"' => in_quotes = true,
            b'{' => brace_depth = brace_depth.saturating_add(1),
            b'}' => brace_depth = brace_depth.saturating_sub(1),
            b'|' if brace_depth == 0 && bytes.get(index + 1) == Some(&b'=') => {
                return Some(index);
            }
            _ => {}
        }
    }
    None
}

fn observe_broker_ingest_error(metrics: &Metrics, error: &BrokerError) {
    metrics.observe_ingest(
        if matches!(error, BrokerError::Overloaded) {
            "backpressure"
        } else {
            "error"
        },
        0,
    );
}

fn empty_selector() -> String {
    "{}".to_owned()
}

const fn minimum_timestamp() -> i64 {
    i64::MIN
}

const fn maximum_timestamp() -> i64 {
    i64::MAX
}

const fn default_query_limit() -> usize {
    100
}

struct TailSubscriberGuard(Metrics);

impl Drop for TailSubscriberGuard {
    fn drop(&mut self) {
        self.0.dec_tail_subscribers();
    }
}

#[derive(Debug)]
pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    context: Option<String>,
    retry_after: bool,
}

impl ApiError {
    fn invalid(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            message: message.into(),
            context: None,
            retry_after: false,
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal_error",
            message: message.into(),
            context: None,
            retry_after: false,
        }
    }

    fn json_rejection(error: &JsonRejection) -> Self {
        Self {
            status: error.status(),
            code: "invalid_json",
            message: error.body_text(),
            context: None,
            retry_after: false,
        }
    }

    pub(crate) fn from_broker(error: BrokerError) -> Self {
        match error {
            BrokerError::InvalidRead(reason) => Self::invalid("invalid_read", reason),
            BrokerError::Overloaded => Self {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "backpressure",
                message: "a partition writer queue is full; retry with backoff".to_owned(),
                context: None,
                retry_after: true,
            },
            other => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "storage_unavailable",
                message: other.to_string(),
                context: None,
                retry_after: true,
            },
        }
    }

    fn with_context(mut self, context: impl Into<String>) -> Self {
        self.context = Some(context.into());
        self
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(json!({
                "error": {
                    "code": self.code,
                    "message": self.message,
                    "context": self.context,
                }
            })),
        )
            .into_response();
        if self.retry_after {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_loki_line_filter() {
        let (selector, contains) = split_loki_query(r#"{service="api"} |= "timed out""#).unwrap();
        assert_eq!(selector, r#"{service="api"}"#);
        assert_eq!(contains.as_deref(), Some("timed out"));
    }

    #[test]
    fn line_filter_operator_inside_quotes_is_not_treated_as_pipeline_syntax() {
        let (selector, contains) =
            split_loki_query(r#"{expression="a|=b"} |= "message |= value""#).unwrap();
        assert_eq!(selector, r#"{expression="a|=b"}"#);
        assert_eq!(contains.as_deref(), Some("message |= value"));
    }

    #[test]
    fn validates_label_names() {
        assert!(valid_label_name("service_name"));
        assert!(!valid_label_name("9service"));
        assert!(!valid_label_name("service-name"));
    }
}
