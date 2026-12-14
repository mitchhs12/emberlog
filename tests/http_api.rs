use std::{net::SocketAddr, path::Path, time::Duration};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, Response, StatusCode, header},
};
use emberlog::{AppState, Broker, ServerConfig, router};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const TEST_BODY_LIMIT: usize = 1024 * 1024;

fn test_config(data_dir: &Path, partitions: usize) -> ServerConfig {
    ServerConfig {
        bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        data_dir: data_dir.to_path_buf(),
        partitions,
        segment_max_bytes: 64 * 1024,
        queue_capacity: 32,
        batch_max_records: 32,
        batch_delay_ms: 0,
        max_body_bytes: TEST_BODY_LIMIT,
        tail_capacity: 64,
    }
}

fn test_app(config: &ServerConfig) -> (Broker, Router) {
    let broker = Broker::open(config).unwrap();
    let app = router(AppState::new(broker.clone(), config));
    (broker, app)
}

fn request(method: Method, uri: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .body(body)
        .unwrap()
}

fn json_request(method: Method, uri: &str, value: &Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(&value).unwrap()))
        .unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> Response<Body> {
    app.clone().oneshot(request).await.unwrap()
}

async fn response_json(response: Response<Body>) -> Value {
    let body = to_bytes(response.into_body(), TEST_BODY_LIMIT)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn response_text(response: Response<Body>) -> String {
    let body = to_bytes(response.into_body(), TEST_BODY_LIMIT)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn native_append_and_query_round_trip() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 2);
    let (broker, app) = test_app(&config);

    let response = send(
        &app,
        json_request(
            Method::POST,
            "/v1/records",
            &json!({
                "records": [
                    {
                        "timestamp_ns": 100,
                        "labels": {"env": "test", "service": "api"},
                        "line": "request complete"
                    },
                    {
                        "timestamp_ns": 200,
                        "labels": {"env": "test", "service": "api"},
                        "line": "request failed"
                    },
                    {
                        "timestamp_ns": 300,
                        "labels": {"env": "test", "service": "worker"},
                        "line": "request complete"
                    }
                ]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let append = response_json(response).await;
    assert_eq!(append["accepted"], 3);
    assert_eq!(append["durability"], "fsync");
    assert_eq!(append["positions"].as_array().unwrap().len(), 3);
    assert_eq!(
        append["positions"][0]["partition"],
        append["positions"][1]["partition"]
    );
    assert_eq!(append["positions"][0]["offset"], 0);
    assert_eq!(append["positions"][1]["offset"], 1);

    let response = send(
        &app,
        request(
            Method::GET,
            "/v1/records?selector=%7Bservice%3D%22api%22%7D&start=50&end=250&limit=10&contains=complete&direction=forward",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let query = response_json(response).await;
    assert_eq!(query["count"], 1);
    assert_eq!(query["records"][0]["timestamp_ns"], 100);
    assert_eq!(query["records"][0]["labels"]["service"], "api");
    assert_eq!(query["records"][0]["line"], "request complete");

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn loki_push_and_query_range_round_trip() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 2);
    let (broker, app) = test_app(&config);

    let response = send(
        &app,
        json_request(
            Method::POST,
            "/loki/api/v1/push",
            &json!({
                "streams": [
                    {
                        "stream": {"instance": "a", "job": "edge"},
                        "values": [
                            ["1000", "request complete"],
                            ["2000", "error: upstream unavailable"]
                        ]
                    },
                    {
                        "stream": {"instance": "b", "job": "worker"},
                        "values": [["1500", "error: unrelated"]]
                    }
                ]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(response_text(response).await.is_empty());

    let response = send(
        &app,
        request(
            Method::GET,
            "/loki/api/v1/query_range?query=%7Bjob%3D%22edge%22%7D%20%7C%3D%20%22error%22&start=900&end=2100&limit=10&direction=forward",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let query = response_json(response).await;
    assert_eq!(query["status"], "success");
    assert_eq!(query["data"]["resultType"], "streams");
    assert_eq!(query["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(
        query["data"]["result"][0]["stream"],
        json!({"instance": "a", "job": "edge"})
    );
    assert_eq!(
        query["data"]["result"][0]["values"],
        json!([["2000", "error: upstream unavailable"]])
    );

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn durable_records_survive_graceful_shutdown_and_reopen() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 1);
    let (first_broker, first_app) = test_app(&config);

    let response = send(
        &first_app,
        json_request(
            Method::POST,
            "/v1/records",
            &json!({
                "records": [{
                    "timestamp_ns": 42,
                    "labels": {"service": "durable"},
                    "line": "before restart"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let first_append = response_json(response).await;
    assert_eq!(
        first_append["positions"][0],
        json!({"partition": 0, "offset": 0})
    );

    first_broker.shutdown().await.unwrap();
    drop(first_app);
    drop(first_broker);

    let (second_broker, second_app) = test_app(&config);
    let response = send(
        &second_app,
        request(
            Method::GET,
            "/v1/records?selector=%7Bservice%3D%22durable%22%7D&start=0&end=100&limit=10",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let query = response_json(response).await;
    assert_eq!(query["count"], 1);
    assert_eq!(query["records"][0]["partition"], 0);
    assert_eq!(query["records"][0]["offset"], 0);
    assert_eq!(query["records"][0]["line"], "before restart");

    let response = send(
        &second_app,
        json_request(
            Method::POST,
            "/v1/records",
            &json!({
                "records": [{
                    "timestamp_ns": 43,
                    "labels": {"service": "durable"},
                    "line": "after restart"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let second_append = response_json(response).await;
    assert_eq!(
        second_append["positions"][0],
        json!({"partition": 0, "offset": 1})
    );

    second_broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_payloads_and_selectors_return_structured_errors() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 1);
    let (broker, app) = test_app(&config);

    let malformed = Request::builder()
        .method(Method::POST)
        .uri("/v1/records")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"records":"#))
        .unwrap();
    let response = send(&app, malformed).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "invalid_json");

    let response = send(
        &app,
        json_request(
            Method::POST,
            "/loki/api/v1/push",
            &json!({
                "streams": [{
                    "stream": {"service": "api"},
                    "values": [["not-a-timestamp", "line"]]
                }]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "invalid_timestamp");

    let response = send(
        &app,
        request(
            Method::GET,
            "/v1/records?selector=%7Bservice%3D~%22api.%2A%22%7D",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "invalid_selector");

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn health_readiness_partitions_and_metrics_describe_the_broker() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 2);
    let (broker, app) = test_app(&config);

    let response = send(&app, request(Method::GET, "/healthz", Body::empty())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let health = response_json(response).await;
    assert_eq!(health["status"], "live");
    assert_eq!(health["partitions"].as_array().unwrap().len(), 2);

    let response = send(&app, request(Method::GET, "/readyz", Body::empty())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let readiness = response_json(response).await;
    assert_eq!(readiness["status"], "ready");

    let response = send(
        &app,
        json_request(
            Method::POST,
            "/v1/records",
            &json!({
                "records": [{
                    "timestamp_ns": 7,
                    "labels": {"service": "metrics"},
                    "line": "count me"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let response = send(&app, request(Method::GET, "/v1/partitions", Body::empty())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let partitions = response_json(response).await;
    let partitions = partitions.as_array().unwrap();
    assert_eq!(partitions.len(), 2);
    assert!(
        partitions
            .iter()
            .all(|partition| partition["healthy"] == true)
    );
    assert_eq!(
        partitions
            .iter()
            .map(|partition| partition["next_offset"].as_u64().unwrap())
            .sum::<u64>(),
        1
    );

    let response = send(&app, request(Method::GET, "/metrics", Body::empty())).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let metrics = response_text(response).await;
    assert!(metrics.contains("emberlog_ingest_requests_total{status=\"success\"} 1"));
    assert!(metrics.contains("emberlog_records_ingested_total 1"));
    assert!(metrics.contains("emberlog_wal_fsync_duration_seconds_count 1"));

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tail_emits_a_record_only_after_its_durable_commit() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 1);
    let (broker, app) = test_app(&config);

    let response = send(
        &app,
        request(
            Method::GET,
            "/v1/tail?selector=%7Bservice%3D%22tail-test%22%7D",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut events = response.into_body().into_data_stream();

    let append = send(
        &app,
        json_request(
            Method::POST,
            "/v1/records",
            &json!({
                "records": [{
                    "timestamp_ns": 99,
                    "labels": {"service": "tail-test"},
                    "line": "committed event"
                }]
            }),
        ),
    )
    .await;
    assert_eq!(append.status(), StatusCode::CREATED);

    let chunk = tokio::time::timeout(Duration::from_secs(1), events.next())
        .await
        .expect("tail event timed out")
        .expect("tail stream ended")
        .expect("tail stream returned an error");
    let event = String::from_utf8(chunk.to_vec()).unwrap();
    assert!(event.contains("event: record"));
    assert!(event.contains("committed event"));

    drop(events);
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn dashboard_reports_committed_storage_without_serving_files_or_payloads() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path(), 2);
    let (broker, app) = test_app(&config);
    for (suffix, content) in [
        ("", "text/html"),
        ("/", "text/html"),
        ("/style.css", "text/css"),
        ("/app.js", "text/javascript"),
        ("/mark.svg", "image/svg+xml"),
        ("/replay.json", "application/json"),
    ] {
        let path = format!("/dashboard{suffix}");
        let reply = send(&app, request(Method::GET, &path, Body::empty())).await;
        assert_eq!(reply.status(), StatusCode::OK);
        assert!(
            reply.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with(content)
        );
        assert!(
            reply.headers()[header::CONTENT_SECURITY_POLICY]
                .to_str()
                .unwrap()
                .contains("script-src 'self'")
        );
        assert!(!response_text(reply).await.is_empty());
    }
    let posts = (0..6).map(|i|json!({"labels":{"service":"hidden-name"},"line":format!("{i}{}","X".repeat(30000))})).collect::<Vec<_>>();
    let ack = send(
        &app,
        json_request(Method::POST, "/v1/records", &json!({"records":posts})),
    )
    .await;
    assert_eq!(ack.status(), StatusCode::CREATED);
    let reply = send(&app, request(Method::GET, "/dashboard/data", Body::empty())).await;
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.headers()[header::CACHE_CONTROL], "no-store");
    let raw = response_text(reply).await;
    assert!(!raw.contains("hidden-name") && !raw.contains("partition-000"));
    let data: Value = serde_json::from_str(&raw).unwrap();
    assert!(data["cluster"].is_null());
    let parts = data["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), 2);
    let occupied = parts.iter().find(|p| p["offset"] == 6).unwrap();
    assert_eq!(occupied["segments"], 3);
    let total: u64 = occupied["recent_bytes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .sum();
    assert_eq!(occupied["bytes"], total);
    assert!(total > 180_000);
    let forbidden = send(
        &app,
        request(Method::POST, "/dashboard/data", Body::empty()),
    )
    .await;
    assert_eq!(forbidden.status(), StatusCode::METHOD_NOT_ALLOWED);
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_ends_idle_tails_before_http_drain() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 1);
    let broker = Broker::open(&config).unwrap();
    let state = AppState::new(broker.clone(), &config);
    let app = router(state.clone());
    let tail = || send(&app, request(Method::GET, "/v1/tail", Body::empty()));
    let mut stream = tail().await.into_body().into_data_stream();
    let task = tokio::spawn(async move { stream.next().await });
    tokio::task::yield_now().await;
    state.stop_streams();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    // Requests accepted just before shutdown may only start streaming after the signal.
    let mut late = tail().await.into_body().into_data_stream();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), late.next())
            .await
            .unwrap()
            .is_none()
    );
    broker.shutdown().await.unwrap();
}

async fn fetch(app: &Router, uri: &str) -> Value {
    let response = send(app, request(Method::GET, uri, Body::empty())).await;
    assert_eq!(response.status(), StatusCode::OK, "{uri}");
    response_json(response).await
}

async fn write_rows(app: &Router, rows: &[Value]) -> Vec<Value> {
    let response = send(
        app,
        json_request(Method::POST, "/v1/records", &json!({"records": rows})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    response_json(response).await["positions"]
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn cursor_crosses_ties_and_restarts_without_admitting_late_writes() {
    let data = TempDir::new().unwrap();
    let config = test_config(data.path(), 4);
    let (broker, app) = test_app(&config);
    let rows: Vec<_> = (0..1101)
        .map(|i| {
            json!({
                "labels": {"request": i.to_string(), "source": "book"},
                "line": format!("row-{i}"),
                "timestamp_ns": if i < 1001 { 17 } else { i % 31 }
            })
        })
        .collect();
    let mut expected = Vec::new();
    for batch in rows.chunks(500) {
        for (pos, row) in write_rows(&app, batch).await.iter().zip(batch) {
            expected.push((
                row["timestamp_ns"].as_i64().unwrap(),
                pos["partition"].as_u64().unwrap(),
                pos["offset"].as_u64().unwrap(),
                row["line"].clone(),
            ));
        }
    }
    expected.sort_by_key(|r| (r.0, r.1, r.2));
    let query = "/v1/records?contains=row-&start=0&end=30";
    let mut searches = Vec::new();
    for direction in ["forward", "backward"] {
        let url = format!("{query}&direction={direction}");
        let first = fetch(&app, &format!("{url}&paginate=true&limit=500")).await;
        assert_eq!(first["count"], 500);
        searches.push((url, first));
    }
    write_rows(&app, &rows[..25]).await;
    broker.shutdown().await.unwrap();
    drop(app);
    let (broker, app) = test_app(&config);
    for (url, mut page) in searches {
        let ends = page["high_watermarks"].clone();
        let mut seen = Vec::new();
        loop {
            assert_eq!(page["high_watermarks"], ends);
            for row in page["records"].as_array().unwrap() {
                seen.push((
                    row["timestamp_ns"].as_i64().unwrap(),
                    row["partition"].as_u64().unwrap(),
                    row["offset"].as_u64().unwrap(),
                    row["line"].clone(),
                ));
            }
            let Some(token) = page["next_cursor"].as_str() else {
                break;
            };
            assert!(seen.len() < rows.len());
            let uri = format!("{url}&limit=137&cursor={token}");
            page = fetch(&app, &uri).await;
            assert_eq!(page, fetch(&app, &uri).await);
        }
        assert_eq!(seen, expected);
        expected.reverse();
    }
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn offset_replay_is_contiguous_across_blocks_and_rotations() {
    let data = TempDir::new().unwrap();
    let (broker, app) = test_app(&test_config(data.path(), 1));
    let rows: Vec<_> = (0..900)
        .map(|i| {
            json!({
                "labels": {"source":"one"},
                "line":format!("row-{i}"),
                "timestamp_ns": 50 - (i % 91)
            })
        })
        .collect();
    write_rows(&app, &rows).await;
    let path = "/v1/replay?partition=0";
    let page = fetch(&app, &format!("{path}&offset=127&limit=500")).await;
    assert_eq!(page["until"], 900);
    assert_eq!(page["next_offset"], 627);
    write_rows(&app, &rows[..5]).await;
    let tail = fetch(&app, &format!("{path}&offset=627&limit=500&until=900")).await;
    assert_eq!(tail["next_offset"], 900);
    assert_eq!(tail["count"], 273);
    for (offset, row) in (127..900).zip(
        page["records"]
            .as_array()
            .unwrap()
            .iter()
            .chain(tail["records"].as_array().unwrap()),
    ) {
        assert_eq!(row["offset"], offset);
        assert_eq!(row["line"], rows[offset]["line"]);
    }
    assert_eq!(
        fetch(&app, &format!("{path}&offset=900&until=900")).await["count"],
        0
    );
    assert_eq!(fetch(&app, &format!("{path}&offset=900")).await["count"], 5);
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn cursor_and_replay_reject_wrong_history_filters_and_invalid_bounds() {
    let data = TempDir::new().unwrap();
    let other = TempDir::new().unwrap();
    let (broker, app) = test_app(&test_config(data.path(), 1));
    let (second, foreign) = test_app(&test_config(other.path(), 1));
    let row = json!({"labels":{"feed":"A"}, "timestamp_ns":1, "line":"one"});
    write_rows(&app, &[row.clone(), row]).await;
    let row = json!({"labels":{"feed":"B"}, "timestamp_ns":1, "line":"two"});
    write_rows(&foreign, &[row.clone(), row]).await;
    let once = fetch(&app, "/v1/records?limit=1").await;
    assert_eq!(once.as_object().unwrap().len(), 2);
    let full = fetch(&app, "/v1/records?limit=2&paginate=true").await;
    assert!(full["next_cursor"].is_null());
    let first = fetch(&app, "/v1/records?limit=1&paginate=true").await;
    let token = first["next_cursor"].as_str().unwrap();
    let path = format!("/v1/records?cursor={token}");
    for (target, uri) in [
        (&app, format!("{path}&direction=backward")),
        (&app, format!("{path}&end=2")),
        (&app, format!("{path}&contains=one")),
        (&app, format!("{path}&selector=%7Bfeed%3D%22A%22%7D")),
        (&app, format!("{path}X")),
        (&foreign, path),
    ] {
        let response = send(target, request(Method::GET, &uri, Body::empty())).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    for args in [
        "partition=1",
        "partition=0&offset=3",
        "partition=0&offset=2&until=1",
        "partition=0&until=3",
        "partition=0&limit=0",
        "partition=0&limit=501",
        "partition=0&contains=one",
        "offset=1",
    ] {
        let response = send(
            &app,
            request(Method::GET, &format!("/v1/replay?{args}"), Body::empty()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{args}");
    }
    second.shutdown().await.unwrap();
    broker.shutdown().await.unwrap();
}
