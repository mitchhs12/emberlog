use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use emberlog::{
    AppState, Broker, ServerConfig,
    config::{DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_RECORDS_PER_REQUEST},
    model::{AppendRecord, AppendRequest, RecordPosition, now_ns},
    query::Direction,
    router,
};
use futures_util::{StreamExt, TryStreamExt};
use reqwest::{Client, Response, StatusCode};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const DEFAULT_URL: &str = "http://127.0.0.1:3100";

#[derive(Debug, Parser)]
#[command(
    name = "emberlog",
    version,
    about = "A crash-safe, partitioned log broker with a Loki-compatible API"
)]
struct Cli {
    /// Emit structured JSON logs instead of human-readable logs.
    #[arg(long, global = true, env = "EMBERLOG_JSON_LOGS")]
    json_logs: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the `EmberLog` HTTP server.
    Serve(ServerConfig),
    /// Run a Raft node with an optional mutually authenticated peer listener.
    #[cfg(feature = "cluster")]
    Cluster(emberlog::cluster::ClusterArgs),
    /// Append one durable log record.
    Push(PushArgs),
    /// Query persisted records.
    Query(QueryArgs),
    /// Follow newly committed records as server-sent events.
    Tail(TailArgs),
    /// Run a deterministic concurrent ingestion workload.
    Load(LoadArgs),
}

#[derive(Debug, Args)]
struct PushArgs {
    #[arg(long, default_value = DEFAULT_URL)]
    url: String,

    /// Label in key=value form. Repeat for multiple labels.
    #[arg(long = "label", required = true)]
    labels: Vec<String>,

    /// Nanosecond Unix timestamp; defaults to the current time.
    #[arg(long)]
    timestamp_ns: Option<i64>,

    /// Log line. If omitted, the line is read from standard input.
    message: Option<String>,
}

#[derive(Debug, Args)]
struct QueryArgs {
    #[arg(long, default_value = DEFAULT_URL)]
    url: String,

    #[arg(long, default_value = "{}")]
    selector: String,

    #[arg(long)]
    start_ns: Option<i64>,

    #[arg(long)]
    end_ns: Option<i64>,

    #[arg(long, default_value_t = 100)]
    limit: usize,

    #[arg(long)]
    contains: Option<String>,

    #[arg(long, default_value = "forward")]
    direction: Direction,
}

#[derive(Debug, Args)]
struct TailArgs {
    #[arg(long, default_value = DEFAULT_URL)]
    url: String,

    #[arg(long, default_value = "{}")]
    selector: String,

    #[arg(long)]
    contains: Option<String>,
}

#[derive(Debug, Args)]
struct LoadArgs {
    #[arg(long, default_value = DEFAULT_URL)]
    url: String,

    /// Total number of records to submit.
    #[arg(long, default_value_t = 10_000)]
    records: usize,

    /// Records in each durable HTTP request.
    #[arg(long, default_value_t = 100)]
    batch_size: usize,

    /// Maximum in-flight HTTP requests.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,

    /// Number of distinct label sets used by the workload.
    #[arg(long, default_value_t = 16)]
    streams: usize,

    /// Pad each synthetic log line to this many ASCII bytes, excluding labels and JSON.
    #[arg(long)]
    line_bytes: Option<usize>,

    /// Emit the measured workload as one JSON object.
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.json_logs)?;

    match cli.command {
        Command::Serve(config) => serve(config).await,
        #[cfg(feature = "cluster")]
        Command::Cluster(args) => emberlog::cluster::serve(args, shutdown_signal()).await,
        Command::Push(args) => push(args).await,
        Command::Query(args) => query(args).await,
        Command::Tail(args) => tail(args).await,
        Command::Load(args) => load(args).await,
    }
}

fn init_tracing(json_logs: bool) -> Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("emberlog=info,tower_http=info"));
    if json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .try_init()
            .map_err(|error| anyhow::anyhow!("failed to initialize tracing: {error}"))?;
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .try_init()
            .map_err(|error| anyhow::anyhow!("failed to initialize tracing: {error}"))?;
    }
    Ok(())
}

async fn serve(config: ServerConfig) -> Result<()> {
    config.validate()?;
    let broker = Broker::open(&config).context("failed to open EmberLog storage")?;
    let state = AppState::new(broker.clone(), &config);
    let app = router(state.clone());
    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .with_context(|| format!("failed to bind {}", config.bind))?;
    // Port zero asks the OS for a free port. Report the socket we actually own.
    info!(address = %listener.local_addr()?, "EmberLog is ready");

    let server_result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            state.stop_streams();
        })
        .await;
    info!("draining partition writers");
    broker
        .shutdown()
        .await
        .context("failed to stop partition writers")?;
    server_result.context("HTTP server failed")?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(error) => {
                warn!(%error, "failed to install SIGTERM handler; falling back to Ctrl-C");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(error) = result {
                    warn!(%error, "Ctrl-C handler failed");
                }
            }
            _ = terminate.recv() => {}
        }
    }

    #[cfg(not(unix))]
    if let Err(error) = tokio::signal::ctrl_c().await {
        warn!(%error, "Ctrl-C handler failed");
    }
}

async fn push(args: PushArgs) -> Result<()> {
    let labels = parse_labels(args.labels)?;
    let message = if let Some(message) = args.message {
        message
    } else {
        let mut message = String::new();
        io::stdin().read_to_string(&mut message)?;
        message.trim_end_matches(['\r', '\n']).to_owned()
    };
    let payload = AppendRequest {
        records: vec![AppendRecord {
            timestamp_ns: args.timestamp_ns,
            labels,
            line: message,
        }],
    };
    let response = Client::new()
        .post(endpoint(&args.url, "/v1/records"))
        .json(&payload)
        .send()
        .await
        .context("failed to reach EmberLog")?;
    let response = require_success(response).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&response.json::<serde_json::Value>().await?)?
    );
    Ok(())
}

async fn query(args: QueryArgs) -> Result<()> {
    let mut params = vec![
        ("selector", args.selector),
        ("limit", args.limit.to_string()),
        ("direction", direction_name(args.direction).to_owned()),
    ];
    if let Some(start) = args.start_ns {
        params.push(("start", start.to_string()));
    }
    if let Some(end) = args.end_ns {
        params.push(("end", end.to_string()));
    }
    if let Some(contains) = args.contains {
        params.push(("contains", contains));
    }
    let response = Client::new()
        .get(endpoint(&args.url, "/v1/records"))
        .query(&params)
        .send()
        .await
        .context("failed to reach EmberLog")?;
    let response = require_success(response).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&response.json::<serde_json::Value>().await?)?
    );
    Ok(())
}

async fn tail(args: TailArgs) -> Result<()> {
    let mut params = vec![("selector", args.selector)];
    if let Some(contains) = args.contains {
        params.push(("contains", contains));
    }
    let response = Client::new()
        .get(endpoint(&args.url, "/v1/tail"))
        .query(&params)
        .send()
        .await
        .context("failed to reach EmberLog")?;
    let response = require_success(response).await?;
    let mut bytes = response.bytes_stream();
    while let Some(chunk) = bytes.next().await {
        io::stdout().write_all(&chunk?)?;
        io::stdout().flush()?;
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct LoadAck {
    accepted: usize,
    durability: String,
    positions: Vec<RecordPosition>,
}

impl LoadAck {
    fn verify(&self, count: usize) -> Result<()> {
        anyhow::ensure!(
            self.accepted == count && self.positions.len() == count && self.durability == "fsync",
            "expected {count} durable positions, got {} accepted, {} positions and durability {}",
            self.accepted,
            self.positions.len(),
            self.durability
        );
        Ok(())
    }
}

fn load_record(
    sequence: usize,
    streams: usize,
    timestamp_ns: i64,
    width: Option<usize>,
) -> AppendRecord {
    let mut line = format!("load record sequence={sequence}");
    if let Some(bytes) = width {
        line.extend(std::iter::repeat_n('x', bytes.saturating_sub(line.len())));
    }
    AppendRecord {
        timestamp_ns: Some(timestamp_ns),
        labels: BTreeMap::from([
            ("service".to_owned(), format!("load-{}", sequence % streams)),
            ("source".to_owned(), "emberlog-load".to_owned()),
        ]),
        line,
    }
}

fn validate_workload(args: &LoadArgs) -> Result<u32> {
    if args.records == 0 || args.batch_size == 0 || args.concurrency == 0 || args.streams == 0 {
        bail!("records, batch-size, concurrency, and streams must all be greater than zero");
    }
    let total = u32::try_from(args.records)
        .context("load generator accepts at most 4,294,967,295 records per run")?;
    if args.batch_size > DEFAULT_MAX_RECORDS_PER_REQUEST {
        bail!("batch-size cannot exceed {DEFAULT_MAX_RECORDS_PER_REQUEST} records");
    }
    if let Some(bytes) = args.line_bytes {
        let minimum = format!("load record sequence={}", total - 1).len();
        if !(minimum..=DEFAULT_MAX_LINE_BYTES).contains(&bytes) {
            bail!("line-bytes must be between {minimum} and {DEFAULT_MAX_LINE_BYTES}");
        }
    }

    Ok(total)
}

async fn load(args: LoadArgs) -> Result<()> {
    let total = validate_workload(&args)?;
    let client = Client::new();
    let url = endpoint(&args.url, "/v1/records");
    let batches = args.records.div_ceil(args.batch_size);
    let started = Instant::now();
    let requests = futures_util::stream::iter((0..batches).map(|batch_index| {
        let client = client.clone();
        let url = url.clone();
        let first = batch_index * args.batch_size;
        let count = args.batch_size.min(args.records - first);
        let streams = args.streams;
        async move {
            let request_started = Instant::now();
            let base_timestamp = now_ns();
            let records = (0..count)
                .map(|within_batch| {
                    let sequence = first + within_batch;
                    let timestamp =
                        base_timestamp.saturating_add(i64::try_from(sequence).unwrap_or(i64::MAX));
                    load_record(sequence, streams, timestamp, args.line_bytes)
                })
                .collect();
            let response = client
                .post(url)
                .json(&AppendRequest { records })
                .send()
                .await
                .context("load request failed")?;
            let response = require_success(response).await?;
            anyhow::ensure!(
                response.status() == StatusCode::CREATED,
                "expected HTTP 201"
            );
            // Include the entire acknowledgement in latency and allow connection reuse.
            response.json::<LoadAck>().await?.verify(count)?;
            Ok::<_, anyhow::Error>((count, request_started.elapsed()))
        }
    }))
    .buffer_unordered(args.concurrency)
    .try_collect::<Vec<_>>()
    .await?;

    let elapsed = started.elapsed();
    let mut accepted = 0_usize;
    let mut latencies = Vec::with_capacity(batches);
    for (count, latency) in requests {
        accepted += count;
        latencies.push(latency);
    }
    latencies.sort_unstable();

    anyhow::ensure!(accepted == args.records, "incomplete load run");
    let throughput = f64::from(total) / elapsed.as_secs_f64();
    if args.json {
        println!(
            "{}",
            serde_json::json!({
                "records": accepted,
                "requests": latencies.len(),
                "batch_size": args.batch_size,
                "concurrency": args.concurrency,
                "streams": args.streams,
                "line_bytes": args.line_bytes,
                "elapsed_seconds": elapsed.as_secs_f64(),
                "records_per_second": throughput,
                "request_latency_ms": {
                    "p50": percentile(&latencies, 50).as_secs_f64() * 1_000.0,
                    "p95": percentile(&latencies, 95).as_secs_f64() * 1_000.0,
                    "p99": percentile(&latencies, 99).as_secs_f64() * 1_000.0,
                }
            })
        );
        return Ok(());
    }
    println!("EmberLog durable ingestion workload");
    println!("  records:       {accepted}");
    println!("  batches:       {}", latencies.len());
    println!("  concurrency:   {}", args.concurrency);
    println!("  elapsed:       {:.3}s", elapsed.as_secs_f64());
    println!("  throughput:    {throughput:.0} records/s");
    println!(
        "  ack p50:       {}",
        format_duration(percentile(&latencies, 50))
    );
    println!(
        "  ack p95:       {}",
        format_duration(percentile(&latencies, 95))
    );
    println!(
        "  ack p99:       {}",
        format_duration(percentile(&latencies, 99))
    );
    Ok(())
}

async fn require_success(response: Response) -> Result<Response> {
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status();
    let body = response
        .text()
        .await
        .unwrap_or_else(|_| "<unreadable body>".to_owned());
    bail!("EmberLog returned {status}: {body}")
}

fn endpoint(base: &str, path: &str) -> String {
    format!("{}{path}", base.trim_end_matches('/'))
}

fn parse_labels(labels: Vec<String>) -> Result<BTreeMap<String, String>> {
    let mut parsed = BTreeMap::new();
    for label in labels {
        let (key, value) = label
            .split_once('=')
            .with_context(|| format!("label `{label}` must use key=value syntax"))?;
        if key.is_empty() {
            bail!("label names must not be empty");
        }
        if parsed.insert(key.to_owned(), value.to_owned()).is_some() {
            bail!("label `{key}` was provided more than once");
        }
    }
    Ok(parsed)
}

const fn direction_name(direction: Direction) -> &'static str {
    match direction {
        Direction::Forward => "forward",
        Direction::Backward => "backward",
    }
}

fn percentile(sorted: &[Duration], percentile: usize) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    // Nearest rank, including the slowest request in small p99 samples.
    let rank = sorted.len().saturating_mul(percentile).div_ceil(100);
    sorted[rank.saturating_sub(1)]
}

fn format_duration(duration: Duration) -> String {
    if duration.as_millis() > 0 {
        format!("{:.2} ms", duration.as_secs_f64() * 1_000.0)
    } else {
        format!("{} us", duration.as_micros())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_percentiles_use_nearest_rank() {
        let samples: Vec<_> = (1..=101).map(Duration::from_millis).collect();
        assert_eq!(percentile(&samples, 50), Duration::from_millis(51));
        assert_eq!(percentile(&samples, 95), Duration::from_millis(96));
        assert_eq!(percentile(&samples[..10], 99), Duration::from_millis(10));
    }

    #[test]
    fn synthetic_lines_have_a_fixed_size_and_rotate_streams() {
        let first = load_record(0, 4, 1, Some(128));
        let last = load_record(99_999, 4, 2, Some(128));
        assert_eq!(first.line.len(), 128);
        assert_eq!(last.line.len(), 128);
        assert_eq!(last.labels["service"], "load-3");
        assert_ne!(first.line, last.line);
    }

    #[test]
    fn partial_or_unconfirmed_writes_do_not_count_as_success() {
        let mut ack = LoadAck {
            accepted: 1,
            positions: vec![RecordPosition {
                partition: 0,
                offset: 0,
            }],
            durability: "fsync".to_owned(),
        };
        assert!(ack.verify(1).is_ok());
        assert!(ack.verify(2).is_err());
        ack.accepted = 2;
        assert!(ack.verify(2).is_err());
        ack.accepted = 1;
        ack.durability = "queued".to_owned();
        assert!(ack.verify(1).is_err());
    }
}
