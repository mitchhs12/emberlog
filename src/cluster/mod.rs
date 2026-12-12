//! Experimental, fixed-membership replication over trusted loopback connections.
//! This command has a separate journal and never imports a single-node WAL.

mod machine;
mod network;
#[cfg(test)]
mod partition_test;
mod store;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::Future,
    io::Cursor,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use clap::Args;
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{sync::Semaphore, time::timeout};

use crate::{
    api::{NativeQueryParams, validate_native_records},
    config::DEFAULT_MAX_BODY_BYTES,
    model::{AppendRequest, AppendResponse, PendingRecord, QueryResponse, RecordPosition, now_ns},
};

const PARTITIONS: usize = 4;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Batch {
    ingested_at_ns: i64,
    records: Vec<PendingRecord>,
}

openraft::declare_raft_types!(TypeConfig:
    D = Batch,
    R = Vec<RecordPosition>,
    SnapshotData = Cursor<Vec<u8>>,
);

type Entry = openraft::Entry<TypeConfig>;
type LogId = openraft::LogId<u64>;

#[derive(Debug, Args)]
pub struct ClusterArgs {
    /// Create a new voter in an empty directory. Omit on every restart.
    #[arg(long)]
    init: bool,
    /// One-based position of this voter in the ordered member list.
    #[arg(long)]
    node_id: u64,
    /// Comma-separated loopback addresses shared by every voter.
    #[arg(long, value_delimiter = ',')]
    members: Vec<SocketAddr>,
    /// Unique identifier shared by this group, pinned in each journal.
    #[arg(long)]
    cluster_id: String,
    /// Dedicated directory for this voter. Never share it with serve or another voter.
    #[arg(long)]
    data_dir: PathBuf,
}

impl ClusterArgs {
    fn voters(&self) -> Result<BTreeMap<u64, BasicNode>> {
        ensure!(
            matches!(self.members.len(), 3 | 5),
            "expected three or five voters"
        );
        ensure!(
            self.members.iter().collect::<BTreeSet<_>>().len() == self.members.len(),
            "each voter needs a unique address"
        );
        ensure!(
            (16..=64).contains(&self.cluster_id.len())
                && self
                    .cluster_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "use a unique 16-64 character alphanumeric cluster id"
        );
        let mut voters = BTreeMap::new();
        for (id, address) in (1_u64..).zip(&self.members) {
            ensure!(
                address.ip().is_loopback() && address.port() != 0,
                "only fixed loopback addresses are supported"
            );
            voters.insert(id, BasicNode::new(address.to_string()));
        }
        ensure!(
            voters.contains_key(&self.node_id),
            "node id outside membership"
        );
        Ok(voters)
    }
}

struct Node {
    id: u64,
    raft: Raft<TypeConfig>,
    view: machine::SharedView,
    identity: String,
    readers: Arc<Semaphore>,
    proposals: Semaphore,
}

impl Node {
    fn unavailable(&self) -> Response {
        let leader = self.raft.metrics().borrow().current_leader;
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "leader or quorum unavailable", "leader": leader
            })),
        )
            .into_response()
    }
}

async fn status(State(node): State<Arc<Node>>) -> Response {
    let metrics = node.raft.metrics().borrow().clone();
    if metrics.running_state.is_err() {
        return node.unavailable();
    }
    let Ok(view) = node.view.read() else {
        return node.unavailable();
    };
    Json(json!({
        "id": node.id, "term": metrics.current_term, "role": format!("{:?}", metrics.state),
        "leader": metrics.current_leader, "last_applied": view.applied.map_or(0, |id| id.index),
        "partitions": view.partitions.iter().map(|p| p.next_offset).collect::<Vec<_>>()
    }))
    .into_response()
}

async fn append(State(node): State<Arc<Node>>, Json(request): Json<AppendRequest>) -> Response {
    let records = match validate_native_records(request.records) {
        Ok(rows) => rows,
        Err(error) => return error.into_response(),
    };
    let Ok(_permit) = node.proposals.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let batch = Batch {
        ingested_at_ns: now_ns(),
        records,
    };
    let write = async {
        // Avoid accumulating proposals on an isolated former leader.
        node.raft.ensure_linearizable().await.ok()?;
        node.raft.client_write(batch).await.ok()
    };
    let Ok(Some(reply)) = timeout(REQUEST_TIMEOUT, write).await else {
        return node.unavailable();
    };
    (
        StatusCode::CREATED,
        Json(AppendResponse {
            accepted: reply.data.len(),
            durability: "quorum",
            positions: reply.data,
        }),
    )
        .into_response()
}

async fn query(State(node): State<Arc<Node>>, Query(params): Query<NativeQueryParams>) -> Response {
    let spec = match params.into_spec() {
        Ok(spec) => spec,
        Err(error) => return error.into_response(),
    };
    let Ok(permit) = node.readers.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    if !matches!(
        timeout(REQUEST_TIMEOUT, node.raft.ensure_linearizable()).await,
        Ok(Ok(_))
    ) {
        return node.unavailable();
    }
    let Ok(view) = node.view.read().map(|v| v.clone()) else {
        return node.unavailable();
    };
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        view.query(&spec)
    })
    .await;
    match result {
        Ok(Ok((records, _))) => Json(QueryResponse {
            count: records.len(),
            records,
        })
        .into_response(),
        _ => node.unavailable(),
    }
}

fn router(node: Arc<Node>) -> Router {
    let public = Router::new()
        .route("/v1/records", post(append).get(query))
        .route("/cluster/status", get(status))
        .layer(DefaultBodyLimit::max(DEFAULT_MAX_BODY_BYTES));
    let peers = Router::new()
        .route("/raft/append", post(network::append))
        .route("/raft/vote", post(network::vote))
        // Up to four client batches plus peer RPC framing.
        .layer(DefaultBodyLimit::max(8 * DEFAULT_MAX_BODY_BYTES));
    public.merge(peers).with_state(node)
}

fn raft_config() -> Result<Arc<Config>> {
    Ok(Arc::new(
        Config {
            cluster_name: "emberlog".to_owned(),
            heartbeat_interval: 150,
            election_timeout_min: 600,
            election_timeout_max: 1200,
            max_payload_entries: 4,
            snapshot_policy: SnapshotPolicy::Never,
            replication_lag_threshold: u64::MAX,
            ..Config::default()
        }
        .validate()?,
    ))
}

// Creation is an explicit operation. A missing journal must never silently
// erase an existing voter's term and voting history.
fn open_journal(args: &ClusterArgs, identity: &str) -> Result<store::Store> {
    if args.init {
        fs::create_dir_all(&args.data_dir)?;
        ensure!(
            fs::read_dir(&args.data_dir)?.next().is_none(),
            "--init requires a new empty directory"
        );
    }
    let path = args.data_dir.join("raft.redb");
    if !args.init {
        ensure!(
            path.symlink_metadata()?.is_file(),
            "expected an existing voter journal"
        );
        for item in fs::read_dir(&args.data_dir)? {
            let item = item?;
            ensure!(
                item.file_name() == "raft.redb"
                    || (item.file_type()?.is_dir()
                        && item
                            .file_name()
                            .to_string_lossy()
                            .starts_with(machine::VIEW_PREFIX)),
                "unexpected file in voter directory"
            );
        }
    }
    store::Store::open(&path, identity.as_bytes())
}

/// Run a fixed-membership, loopback-only Raft node.
///
/// # Errors
/// Returns an error on invalid configuration, journal failures or listener shutdown errors.
pub async fn serve(
    args: ClusterArgs,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let voters = args.voters()?;
    let address = voters[&args.node_id].addr.clone();
    let listener = tokio::net::TcpListener::bind(&address).await?;
    let group = format!(
        "v1:{}:{}",
        args.cluster_id,
        args.members
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    let identity = format!("{group}:{}", args.node_id);
    let storage = open_journal(&args, &identity)?;
    let (machine, view) = machine::Machine::in_voter_dir(&args.data_dir, &identity)?;
    let config = raft_config()?;
    let network = network::Network {
        identity: group,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
    };
    let raft = Raft::new(args.node_id, config, network, storage, machine).await?;
    // Only voter one bootstraps, and only while pristine. No public membership endpoint.
    if args.node_id == 1 && !raft.is_initialized().await? {
        raft.initialize(voters).await?;
    }
    let node = Arc::new(Node {
        id: args.node_id,
        raft: raft.clone(),
        view,
        identity,
        readers: Arc::new(Semaphore::new(4)),
        proposals: Semaphore::new(32),
    });
    tracing::info!(%address, id=args.node_id, "EmberLog cluster voter listening");
    let result = axum::serve(listener, router(node))
        .with_graceful_shutdown(shutdown)
        .await;
    raft.shutdown().await?;
    result?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(path: PathBuf) -> ClusterArgs {
        ClusterArgs {
            node_id: 1,
            init: true,
            members: (1..=3)
                .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
                .collect(),
            cluster_id: "0123456789abcdef".to_owned(),
            data_dir: path,
        }
    }

    #[test]
    fn membership_is_fixed_unique_and_loopback_only() {
        let mut cfg = args(PathBuf::new());
        assert_eq!(cfg.voters().unwrap().len(), 3);
        cfg.node_id = 0;
        assert!(cfg.voters().is_err());
        cfg.node_id = 1;
        cfg.members[2] = cfg.members[1];
        assert!(cfg.voters().is_err());
        cfg.members[2] = "0.0.0.0:8080".parse().unwrap();
        assert!(cfg.voters().is_err());
        cfg.members.pop();
        assert!(cfg.voters().is_err());
    }

    #[test]
    fn restart_requires_the_original_journal_and_init_refuses_existing_data() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = args(root.path().to_owned());
        cfg.init = false;
        assert!(open_journal(&cfg, "one").is_err());
        assert!(!cfg.data_dir.join("raft.redb").exists());
        cfg.init = true;
        drop(open_journal(&cfg, "one").unwrap());
        assert!(open_journal(&cfg, "one").is_err());
        cfg.init = false;
        assert!(open_journal(&cfg, "other").is_err());
        drop(open_journal(&cfg, "one").unwrap());

        let other = tempfile::tempdir().unwrap();
        cfg.data_dir = other.path().to_owned();
        cfg.init = true;
        fs::write(cfg.data_dir.join("manifest.json"), b"preserve").unwrap();
        assert!(open_journal(&cfg, "one").is_err());
        assert!(!cfg.data_dir.join("raft.redb").exists());
    }
}
